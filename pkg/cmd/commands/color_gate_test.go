package commands

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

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
