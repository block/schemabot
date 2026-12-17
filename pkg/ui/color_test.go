package ui

import (
	"bytes"
	"os"
	"testing"

	"github.com/block/spirit/pkg/utils"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// clearColorEnv gives the test a known environment whatever the machine
// running it has set.
func clearColorEnv(t *testing.T) {
	t.Helper()
	t.Setenv("NO_COLOR", "")
	t.Setenv("FORCE_COLOR", "")
	t.Setenv("TERM", "xterm-256color")
	require.NoError(t, os.Unsetenv("FORCE_COLOR"))
}

func regularFile(t *testing.T) *os.File {
	t.Helper()
	f, err := os.CreateTemp(t.TempDir(), "out")
	require.NoError(t, err)
	t.Cleanup(func() { utils.CloseAndLog(f) })
	return f
}

// A redirect to a file, which is not a terminal, takes no color.
func TestSupportsColorsIsOffForAStreamThatIsNotATerminal(t *testing.T) {
	clearColorEnv(t)

	assert.False(t, SupportsColors(regularFile(t)))
}

// FORCE_COLOR turns color on for a stream that is not a terminal, and "0" or
// empty turns it off.
func TestSupportsColorsHonorsForceColor(t *testing.T) {
	clearColorEnv(t)
	f := regularFile(t)

	t.Setenv("FORCE_COLOR", "1")
	assert.True(t, SupportsColors(f))

	t.Setenv("FORCE_COLOR", "0")
	assert.False(t, SupportsColors(f))

	t.Setenv("FORCE_COLOR", "")
	assert.False(t, SupportsColors(f))
}

// NO_COLOR set to any non-empty value turns color off, including where
// FORCE_COLOR turns it on; an empty NO_COLOR is not set.
func TestSupportsColorsHonorsNoColor(t *testing.T) {
	clearColorEnv(t)
	f := regularFile(t)
	t.Setenv("FORCE_COLOR", "1")

	t.Setenv("NO_COLOR", "1")
	assert.False(t, SupportsColors(f))

	t.Setenv("NO_COLOR", "anything")
	assert.False(t, SupportsColors(f))

	t.Setenv("NO_COLOR", "")
	assert.True(t, SupportsColors(f))
}

// TERM=dumb takes no color unless FORCE_COLOR says otherwise.
func TestSupportsColorsIsOffForADumbTerminal(t *testing.T) {
	clearColorEnv(t)
	t.Setenv("TERM", "dumb")

	assert.False(t, SupportsColors(os.Stdout))
}

// A writer that is not a file, such as a buffer, takes no color, even under
// FORCE_COLOR, which is about terminals' files.
func TestWriterSupportsColorsIsOffForAWriterThatIsNotAFile(t *testing.T) {
	clearColorEnv(t)
	t.Setenv("FORCE_COLOR", "1")

	assert.False(t, WriterSupportsColors(&bytes.Buffer{}))
	assert.True(t, WriterSupportsColors(regularFile(t)))
}
