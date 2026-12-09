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
	// Spirit's collation lint message. The wording belongs to Spirit and
	// changes there.
	"; inconsistent across schema": "Spirit lint message",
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

func exemptFromSentenceRule(text string) bool {
	lower := strings.ToLower(text)
	for phrase := range semicolonChainExempt {
		if strings.Contains(lower, phrase) {
			return true
		}
	}
	return false
}
