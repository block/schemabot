package sqlstore

import (
	"os"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Every write to a checks row raises its write revision, or a close cleanup
// that listed the row can delete it after a reopened PR rewrote the same
// values in the same second. Each UPDATE statement and each upsert's update
// list in checks.go has to carry the bump, so a new write that forgets it
// fails here rather than in review.
func TestEveryChecksWriteRaisesWriteRevision(t *testing.T) {
	raw, err := os.ReadFile("checks.go")
	require.NoError(t, err)
	src := string(raw)

	updates := statementsFrom(src, "UPDATE checks", "WHERE")
	require.NotEmpty(t, updates, "checks.go has no UPDATE checks statements to inspect")
	for line, statement := range updates {
		assert.Contains(t, statement, "`+bumpWriteRevision+`", "the UPDATE checks statement at line %d must raise write_revision", line)
	}

	upserts := statementsFrom(src, "[]UpsertAssignment{", "\n\t\t},")
	require.NotEmpty(t, upserts, "checks.go has no upserts to inspect")
	for line, assignments := range upserts {
		assert.Contains(t, assignments, `{Column: "write_revision", Expr: "checks.write_revision + 1"}`, "the upsert at line %d must raise write_revision", line)
	}
}

// statementsFrom returns, keyed by line number, the text from each occurrence
// of start up to the first end that follows it.
func statementsFrom(src, start, end string) map[int]string {
	statements := map[int]string{}
	offset := 0
	for {
		at := strings.Index(src[offset:], start)
		if at < 0 {
			return statements
		}
		at += offset
		stop := strings.Index(src[at:], end)
		if stop < 0 {
			stop = len(src) - at
		}
		statements[strings.Count(src[:at], "\n")+1] = src[at : at+stop]
		offset = at + len(start)
	}
}
