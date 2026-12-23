package templates

import (
	"os"
	"regexp"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// semicolonChainExempt is text SchemaBot shows as another program wrote it,
// so a semicolon inside it is not SchemaBot's wording to change. Each entry
// is matched case-insensitively against the line with its code spans removed.
var semicolonChainExempt = map[string]string{
	// MySQL's own error 1205 text, shown verbatim so an operator can search for it.
	"lock wait timeout exceeded; try restarting transaction": "MySQL server error text",
	// Spirit's redundant_indexes lint message, carried through as Spirit wrote it.
	"has a redundant primary key suffix": "Spirit lint message",
	// The generic frozen-comment headline. Earlier releases recognize it by
	// its text, so it cannot change.
	"progress comment superseded — progress continues in": "headline recognized by text",
}

var (
	fenceLine      = regexp.MustCompile("^\\s*```\\s*([A-Za-z]*)\\s*$")
	inlineCodeSpan = regexp.MustCompile("`[^`\n]*`")
	htmlEntity     = regexp.MustCompile(`&#?[A-Za-z0-9]+;`)
	// A semicolon followed by a word starts a second clause. One followed by
	// a code span or a number separates list items, which stays allowed.
	semicolonClause = regexp.MustCompile(`; +[A-Za-z]`)
)

// codeFenceLanguages are the fenced blocks that hold code rather than
// messages: SQL, diffs and config. A bare or text fence holds terminal output,
// which is a message like any other, so its lines are checked.
var codeFenceLanguages = map[string]bool{"sql": true, "diff": true, "yaml": true}

// Every rendered preview, the PR comments and check summaries as well as the
// terminal output in bare fences, says one thing per sentence. A message that chains clauses with
// semicolons makes the reader parse it to find the part that tells them what
// to do, so SchemaBot writes each fact and each next step as its own sentence.
// The previews in TEMPLATES.md are generated from the production renderers, so
// a new chained message fails here.
func TestRenderedPreviewsUseSentencesNotSemicolonChains(t *testing.T) {
	raw, err := os.ReadFile("../../../TEMPLATES.md")
	require.NoError(t, err, "read the generated previews")
	assert.Empty(t, chainedLines(string(raw)), "rendered messages that join clauses with a semicolon; write each as its own sentence")
}

// The guard reads terminal output inside a bare fence the same way it reads
// PR comment prose, and leaves SQL alone, so a chained CLI message cannot
// pass by being fenced.
func TestChainedLinesChecksTerminalPreviewsAndSkipsSQL(t *testing.T) {
	markdown := strings.Join([]string{
		"A comment line. It reads fine.",
		"```",
		"Error: too many pull requests; retry in 1s",
		"```",
		"```sql",
		"ALTER TABLE `orders` ADD COLUMN `note` text; ALTER TABLE `orders` DROP COLUMN `old`",
		"```",
		"Rows: `a`; `b`; 3; 4",
	}, "\n")
	assert.Equal(t, []string{"Error: too many pull requests; retry in 1s"}, chainedLines(markdown))
}

// chainedLines returns each line of markdown that joins clauses with a
// semicolon, outside code spans and code fences.
func chainedLines(markdown string) []string {
	var chained []string
	inFence, skipFence := false, false
	for line := range strings.SplitSeq(markdown, "\n") {
		if m := fenceLine.FindStringSubmatch(line); m != nil {
			if inFence {
				inFence, skipFence = false, false
			} else {
				inFence, skipFence = true, codeFenceLanguages[strings.ToLower(m[1])]
			}
			continue
		}
		if skipFence {
			continue
		}
		text := htmlEntity.ReplaceAllString(inlineCodeSpan.ReplaceAllString(line, "§"), "'")
		if !semicolonClause.MatchString(text) || exemptFromSentenceRule(text) {
			continue
		}
		chained = append(chained, strings.TrimSpace(line))
	}
	return chained
}

// maxClauseBreaks is the most clause breaks a rendered sentence may carry.
// Each break is a colon, a semicolon, or a comma between two runs of three or
// more words. A shorter run is a list item or a lead-in such as "For
// `payments`,", not a clause, so it does not count.
const maxClauseBreaks = 3

var (
	// sentenceEnd splits a line into sentences.
	sentenceEnd = regexp.MustCompile(`([.!?])\s+`)
	// clauseSeparator splits a sentence at each colon, semicolon and comma,
	// and at a spaced dash, which joins two clauses as a colon does.
	clauseSeparator = regexp.MustCompile(`[,:;]|\s[—–]\s`)
	// markdownLink keeps a link's text and drops its target.
	markdownLink = regexp.MustCompile(`\[([^\]]*)\]\([^)]*\)`)
	// parenthetical drops an aside, whose commas do not join clauses.
	parenthetical = regexp.MustCompile(`\([^)]*\)`)
	// digitGroup removes the separator in a number or a time such as 48,200
	// or 14:30.
	digitGroup = regexp.MustCompile(`(\d)[,:](\d)`)
	// htmlTag drops markup such as <relative-time>, keeping its text.
	htmlTag = regexp.MustCompile(`<[^>]+>`)
	// listLabel drops a lead-in that labels the sentence after it rather than
	// joining a clause to it: a bold label ("**Reason**: "), a code span
	// ("- `users`: ", which is § by then) or a plain label of one or two
	// words ("Next step: "). Longer opening text before a colon is a clause
	// and still counts.
	listLabel = regexp.MustCompile(`^\s*(?:[-*>]\s*|\d+\.\s+)*(?:\*\*[^*]{1,40}?(?::\*\*|\*\*:)|§:|[\p{L}\p{N}'’]+(?: [\p{L}\p{N}'’]+)?:)\s`)
	// word counts the words in a run between separators.
	word = regexp.MustCompile(`[\p{L}\p{N}§'’]+`)
	// notSchemaBotProse marks lines SchemaBot shows as another program wrote
	// them, or that hold data rather than sentences: table rows, HTML, log
	// lines, JSON, and the error text a failure reports.
	notSchemaBotProse = regexp.MustCompile(`^\s*[|<]|^\s*\d{4}-\d{2}-\d{2} |\{"|\*\*(Error|Failure|First failure)[:*]|First failure: |Last error:`)
)

// Every rendered preview reads as plain English: a reader gets each sentence
// on the first pass. A sentence that strings four or more clauses together
// makes the reader hold the first while parsing the rest, so SchemaBot splits
// it into sentences of its own.
func TestRenderedPreviewsReadAsPlainEnglish(t *testing.T) {
	raw, err := os.ReadFile("../../../TEMPLATES.md")
	require.NoError(t, err, "read the generated previews")
	assert.Empty(t, crowdedSentences(string(raw)), "rendered sentences with more than %d clause breaks; split each into shorter sentences", maxClauseBreaks)
}

// The guard counts clause breaks and leaves list items, lead-ins, numbers,
// asides and other programs' text alone.
func TestCrowdedSentencesCountsClausesNotListItems(t *testing.T) {
	markdown := strings.Join([]string{
		"Apply before it starts, and let the change finish: while it holds, the apply is refused, and so is a `start` or `cutover` the change still needs.",
		"An apply that starts before the freeze keeps running through it. During the freeze, the `apply`, `start` and `cutover` commands need `--override`.",
		"Recreate the view, restoring its grants, comment, owner, rules, and column defaults.",
		"- `users`: the table has 48,200 rows (over the 10,000 bound, the limit, the cap, the ceiling).",
		"> ❌ **Error:** table orders failed: preflight check failed: values are unsafe: keep their order, and append new ones",
		"SchemaBot refuses the apply: the freeze is active, and this work must wait, until the freeze ends, before you try again.",
		"45% copied · SchemaBot refuses the apply: the freeze is active, and this work must wait, until it ends, before you try again.",
		"SchemaBot stopped the apply — the freeze started, and this work must wait, until it ends, before you retry.",
	}, "\n")
	assert.Equal(t, []string{
		"Apply before it starts, and let the change finish: while it holds, the apply is refused, and so is a § or § the change still needs.",
		"SchemaBot refuses the apply: the freeze is active, and this work must wait, until the freeze ends, before you try again.",
		"SchemaBot refuses the apply: the freeze is active, and this work must wait, until it ends, before you try again.",
		"SchemaBot stopped the apply — the freeze started, and this work must wait, until it ends, before you retry.",
	}, crowdedSentences(markdown), "a clause before a colon is not a label, a middle dot on the line does not hide a crowded sentence, and a spaced dash joins clauses")
}

// crowdedSentences returns each sentence of markdown, outside code fences,
// with more than maxClauseBreaks clause breaks.
func crowdedSentences(markdown string) []string {
	var crowded []string
	for _, sentence := range proseSentences(markdown) {
		if clauseBreaks(sentence) > maxClauseBreaks {
			crowded = append(crowded, sentence)
		}
	}
	return crowded
}

// proseSentences returns each sentence SchemaBot wrote in markdown: outside
// code fences, with code spans as §, links reduced to their text, and asides,
// markup and lead-in labels removed.
func proseSentences(markdown string) []string {
	var sentences []string
	inFence, skipFence := false, false
	for line := range strings.SplitSeq(markdown, "\n") {
		if m := fenceLine.FindStringSubmatch(line); m != nil {
			if inFence {
				inFence, skipFence = false, false
			} else {
				inFence, skipFence = true, codeFenceLanguages[strings.ToLower(m[1])]
			}
			continue
		}
		if skipFence || notSchemaBotProse.MatchString(line) {
			continue
		}
		text := htmlEntity.ReplaceAllString(inlineCodeSpan.ReplaceAllString(line, "§"), "'")
		text = markdownLink.ReplaceAllString(htmlTag.ReplaceAllString(text, ""), "$1")
		text = digitGroup.ReplaceAllString(parenthetical.ReplaceAllString(text, ""), "$1$2")
		text = listLabel.ReplaceAllString(text, "")
		// A middle dot separates fragments, as on a progress line, so each
		// fragment is read on its own rather than the line being skipped.
		text = strings.ReplaceAll(text, "·", "\n")
		for sentence := range strings.SplitSeq(sentenceEnd.ReplaceAllString(text, "$1\n"), "\n") {
			if sentence = strings.TrimSpace(sentence); sentence != "" {
				sentences = append(sentences, sentence)
			}
		}
	}
	return sentences
}

// spacedDash is a dash with a space on each side, which joins two clauses.
var spacedDash = regexp.MustCompile(`\s[—–]\s`)

// Every rendered preview ends a clause with a full stop, not a dash. A dash
// between two clauses splices them into one sentence the reader has to take
// apart, so SchemaBot writes each clause as its own sentence. A short lead-in
// such as "`users` — 40% copied" still reads as a label.
func TestRenderedPreviewsDoNotSpliceClausesWithADash(t *testing.T) {
	raw, err := os.ReadFile("../../../TEMPLATES.md")
	require.NoError(t, err, "read the generated previews")
	assert.Empty(t, dashSplicedSentences(string(raw)), "rendered sentences that join two clauses with a dash; write each clause as its own sentence")
}

// The guard flags a dash with a clause on each side, and leaves a short
// label or fragment on either side alone, and skips headings and text
// another program wrote.
func TestDashSplicedSentencesFlagsTwoClauses(t *testing.T) {
	markdown := strings.Join([]string{
		"To retry once the failure above is resolved — a new apply plans again from the live schema.",
		"SchemaBot will run the cutover for `eu` next — no action needed.",
		"Rolled back — the table is as it was.",
		"`users` — 40% copied",
		"## PR Comment Command — Waiting for the GitHub Quota Reset",
		"⏭️ Progress comment superseded — progress continues in [a new progress comment](https://example.com).",
	}, "\n")
	assert.Equal(t, []string{
		"To retry once the failure above is resolved — a new apply plans again from the live schema.",
		"SchemaBot will run the cutover for § next — no action needed.",
	}, dashSplicedSentences(markdown))
}

// markdownHeading is a heading line, a title rather than a sentence.
var markdownHeading = regexp.MustCompile(`(?m)^#{1,6} .*$`)

// dashSplicedSentences returns each prose sentence of markdown in which a
// spaced dash has three or more words on both sides. Headings are titles, and
// text another program wrote stays as it was written.
func dashSplicedSentences(markdown string) []string {
	var spliced []string
	for _, sentence := range proseSentences(markdownHeading.ReplaceAllString(markdown, "")) {
		if exemptFromSentenceRule(sentence) {
			continue
		}
		runs := spacedDash.Split(sentence, -1)
		for i := 1; i < len(runs); i++ {
			if len(word.FindAllString(runs[i-1], -1)) >= 3 && len(word.FindAllString(runs[i], -1)) >= 3 {
				spliced = append(spliced, sentence)
				break
			}
		}
	}
	return spliced
}

// clauseBreaks counts the colons and semicolons in sentence, and each comma
// with three or more words on both sides before the next separator.
func clauseBreaks(sentence string) int {
	runs := clauseSeparator.Split(sentence, -1)
	separators := clauseSeparator.FindAllString(sentence, -1)
	breaks := 0
	for i, separator := range separators {
		if separator != "," {
			breaks++
			continue
		}
		if len(word.FindAllString(runs[i], -1)) >= 3 && len(word.FindAllString(runs[i+1], -1)) >= 3 {
			breaks++
		}
	}
	return breaks
}

func exemptFromSentenceRule(text string) bool {
	lower := strings.ToLower(text)
	for phrase := range semicolonChainExempt {
		if strings.Contains(lower, phrase) {
			return true
		}
	}
	return false
}
