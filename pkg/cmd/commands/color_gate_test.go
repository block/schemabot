package commands

import (
	"fmt"
	"os"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/cmd/internal/templates"
	"github.com/block/schemabot/pkg/ui"
)

// clearColorEnv gives the test a known color environment whatever the machine
// running it has set.
func clearColorEnv(t *testing.T) {
	t.Helper()
	t.Setenv("NO_COLOR", "")
	t.Setenv("FORCE_COLOR", "")
	require.NoError(t, os.Unsetenv("FORCE_COLOR"))
}

// The log a person reads in a pipe, a redirect, or a CI job is the same
// lines without escape sequences, so a scraper and a reader see one format.
func TestLogEmitterCarriesNoEscapesWhenStdoutTakesNoColor(t *testing.T) {
	setColors(t, false)
	e := &logEmitter{}

	output := captureOutput(t, func() {
		e.emit("msg", "Table complete", "table", "users", "status", "running", "error", "boom")
	})

	assert.Contains(t, output, " Table complete table=users status=running error=boom\n")
	assert.NotContains(t, output, "\x1b[")
}

// The level tag in `logs` output is colored for a terminal and plain for a
// pipe.
func TestFormatLogLevelIsColoredOnlyWhenStdoutTakesColor(t *testing.T) {
	setColors(t, false)
	for _, level := range []string{"error", "warn", "info", "debug"} {
		assert.NotContains(t, formatLogLevel(level), "\x1b[", "level %s", level)
	}

	setColors(t, true)
	for _, level := range []string{"error", "warn", "info", "debug"} {
		assert.Contains(t, formatLogLevel(level), "\x1b[", "level %s", level)
	}
}

// A command under --json shows its plan on stderr, so the preview takes the
// color decision of stderr, not of the stdout it stands in for. Stderr that is
// redirected to a file gets no escapes even where stdout is a terminal, and
// both stdout and the color decision are restored afterwards.
func TestWriteToTerminalRendersPlainWhenStderrTakesNoColor(t *testing.T) {
	clearColorEnv(t)
	setColors(t, true)
	stdout := os.Stdout
	var duringColors bool

	output := captureStderr(t, func() {
		require.NoError(t, writeToTerminal(true, func() error {
			duringColors = ui.Colors
			fmt.Print(templates.FormatApplyComplete())
			return nil
		}))
	})

	assert.False(t, duringColors)
	assert.Equal(t, "✓ Apply complete!", output)
	assert.True(t, ui.Colors, "the stdout decision is restored")
	assert.Same(t, stdout, os.Stdout, "stdout is restored")
}

// Where stderr takes color and stdout does not, the preview that went to
// stderr is colored, and the stdout decision comes back afterwards.
func TestWriteToTerminalRendersColorWhenStderrTakesColor(t *testing.T) {
	clearColorEnv(t)
	t.Setenv("FORCE_COLOR", "1")
	setColors(t, false)

	output := captureStderr(t, func() {
		require.NoError(t, writeToTerminal(true, func() error {
			fmt.Print(templates.FormatApplyComplete())
			return nil
		}))
	})

	assert.Contains(t, output, templates.SGRGreen+"✓ Apply complete!")
	assert.False(t, ui.Colors, "the stdout decision is restored")
}

// Without a diversion nothing moves, and the color decision stays stdout's.
func TestWriteToTerminalWithoutDiversionLeavesColorAlone(t *testing.T) {
	setColors(t, true)
	var duringColors bool

	require.NoError(t, writeToTerminal(false, func() error {
		duringColors = ui.Colors
		return nil
	}))

	assert.True(t, duringColors)
	assert.True(t, ui.Colors)
}
