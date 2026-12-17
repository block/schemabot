package templates

import (
	"fmt"
	"os"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/block/schemabot/pkg/schema"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/ui"
)

const escapeIntroducer = "\x1b["

// renderedForColorGate renders the output that carries color: a plan's DDL, a
// plan's headers and errors, a progress table, and the completion line.
func renderedForColorGate(t *testing.T) string {
	t.Helper()
	return captureStdout(t, func() {
		WriteEnvironmentHeader("staging")
		WriteSQLChanges([]DDLChange{{
			ChangeType: "ALTER",
			TableName:  "notes",
			DDL:        `ALTER TABLE "public"."notes" ADD CONSTRAINT notes_len CHECK (length(body) > 0) NOT VALID, VALIDATE CONSTRAINT notes_len`,
		}}, schema.DialectPostgres)
		WriteErrors([]string{"initialization needs --environment"})
		fmt.Print(FormatTableProgress(TableProgress{TableName: "notes", ChangeType: "alter", Status: state.Apply.Running}))
		fmt.Print(FormatApplyComplete())
	})
}

// A plan, an error, and progress rendered where stdout takes no color, such as
// a pipe an agent or CI job reads, carry no escape sequence, so DDL copied
// from them is the DDL.
func TestRenderingCarriesNoEscapesWhenStdoutTakesNoColor(t *testing.T) {
	setColors(t, false)

	output := renderedForColorGate(t)

	assert.Contains(t, output, "ALTER TABLE public.notes")
	assert.Contains(t, output, "ADD CONSTRAINT notes_len CHECK (length(body) > 0) NOT VALID, VALIDATE CONSTRAINT notes_len;")
	assert.Contains(t, output, "initialization needs --environment")
	assert.NotContains(t, output, escapeIntroducer)
}

// NO_COLOR wins even where the stream is forced to take color, so a terminal
// whose user set it gets plain text too.
func TestRenderingCarriesNoEscapesUnderNoColor(t *testing.T) {
	t.Setenv("FORCE_COLOR", "1")
	t.Setenv("NO_COLOR", "1")
	setColors(t, ui.SupportsColors(os.Stdout))

	output := renderedForColorGate(t)

	assert.False(t, ui.Colors)
	assert.NotContains(t, output, escapeIntroducer)
}

// Color is still emitted where stdout takes it: keywords blue, the table name
// magenta, and the PostgreSQL keywords that are not MySQL's highlighted with
// the rest.
func TestRenderingIsColoredWhenStdoutTakesColor(t *testing.T) {
	t.Setenv("NO_COLOR", "")
	t.Setenv("FORCE_COLOR", "1")
	setColors(t, ui.SupportsColors(os.Stdout))

	output := renderedForColorGate(t)

	assert.True(t, ui.Colors)
	assert.Contains(t, output, ANSIBlue()+"ALTER"+ANSIReset())
	assert.Contains(t, output, ANSIMagenta()+"public.notes")
	assert.Contains(t, output, ANSIBold()+"Staging"+ANSIReset())
}
