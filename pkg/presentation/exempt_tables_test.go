package presentation

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/block/schemabot/pkg/engine"
)

// Each exemption reason an engine reports is stated once, in its own words,
// so a disclosure never repeats the reason it already gave. A reason that
// names a setting leaves the setting for the surface to format as code.
func TestExemptTablesCause(t *testing.T) {
	assert.Equal(t, ExemptCause{Text: "excluded from this plan by", Setting: "ignore_tables"},
		ExemptTablesCause(engine.ExemptReasonIgnoreTables))
	assert.Equal(t, ExemptCause{Text: "skipped for their leading underscore"},
		ExemptTablesCause(engine.ExemptReasonLeadingUnderscore))
	assert.Equal(t, ExemptCause{Text: "kept because their names mark them as archives"},
		ExemptTablesCause(engine.ExemptReasonArchiveNaming))
	assert.Equal(t, ExemptCause{Text: "left in place", Unrecognized: "retention policy"},
		ExemptTablesCause("retention policy"),
		"a reason SchemaBot has no wording for is still shown, after a statement that stays true")
}
