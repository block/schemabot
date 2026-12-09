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
	fencedBlock    = regexp.MustCompile("(?s)```.*?```")
	inlineCodeSpan = regexp.MustCompile("`[^`\n]*`")
	htmlEntity     = regexp.MustCompile(`&#?[A-Za-z0-9]+;`)
	// A semicolon followed by a word starts a second clause. One followed by
	// a code span or a number separates list items, which stays allowed.
	semicolonClause = regexp.MustCompile(`; +[A-Za-z]`)
)

// Every rendered preview, the PR comments and check summaries as well as the
// CLI output, says one thing per sentence. A message that chains clauses with
// semicolons makes the reader parse it to find the part that tells them what
// to do, so SchemaBot writes each fact and each next step as its own sentence.
// The previews in TEMPLATES.md are generated from the production renderers, so
// a new chained message fails here.
func TestRenderedPreviewsUseSentencesNotSemicolonChains(t *testing.T) {
	raw, err := os.ReadFile("../../../TEMPLATES.md")
	require.NoError(t, err, "read the generated previews")

	prose := fencedBlock.ReplaceAllString(string(raw), "")
	var chained []string
	for line := range strings.SplitSeq(prose, "\n") {
		text := htmlEntity.ReplaceAllString(inlineCodeSpan.ReplaceAllString(line, "§"), "'")
		if !semicolonClause.MatchString(text) || exemptFromSentenceRule(text) {
			continue
		}
		chained = append(chained, strings.TrimSpace(line))
	}
	assert.Empty(t, chained, "rendered messages that join clauses with a semicolon; write each as its own sentence")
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
