package github

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const keyRotationHeading = "## Rotating the Private Key"

// logLineRow matches a row of the rotation section's log table and captures the
// backticked log message in its first cell.
var logLineRow = regexp.MustCompile("^\\| `([^`]+)` \\|")

// keyRotationLogMessages is the backticked log messages in the rotation
// section's log table.
func keyRotationLogMessages(t *testing.T) []string {
	t.Helper()
	data, err := os.ReadFile("../../docs/github-app-setup.md")
	require.NoError(t, err)

	var messages []string
	inSection := false
	for line := range strings.SplitSeq(string(data), "\n") {
		if strings.HasPrefix(line, "## ") {
			inSection = line == keyRotationHeading
			continue
		}
		if m := logLineRow.FindStringSubmatch(line); inSection && m != nil {
			messages = append(messages, m[1])
		}
	}
	return messages
}

// loggingSource is the non-test Go source of the packages that log the rotation
// messages: the GitHub client and server startup.
func loggingSource(t *testing.T) string {
	t.Helper()
	var source strings.Builder
	for _, dir := range []string{".", "../serve"} {
		files, err := filepath.Glob(filepath.Join(dir, "*.go"))
		require.NoError(t, err)
		for _, file := range files {
			if strings.HasSuffix(file, "_test.go") {
				continue
			}
			code, err := os.ReadFile(file)
			require.NoError(t, err)
			source.Write(code)
		}
	}
	return source.String()
}

// The log messages the private key rotation guide tells an operator to look
// for are the messages the server logs. A reworded message in the code fails
// here until the guide is updated with it, so an operator searching a log for a
// quoted line still finds it.
func TestKeyRotationLogLinesAreDocumented(t *testing.T) {
	messages := keyRotationLogMessages(t)
	require.Len(t, messages, 4, "the rotation guide's log table should quote four log lines")

	source := loggingSource(t)
	for _, message := range messages {
		assert.Contains(t, source, `"`+message, "the guide quotes a log line the code no longer logs")
	}
}
