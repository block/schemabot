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
	assert.Equal(t, ExemptCause{Text: "excluded by", Setting: "ignore_tables"},
		ExemptTablesCause(engine.ExemptReasonIgnoreTables))
	assert.Equal(t, ExemptCause{Text: "skipped for their leading underscore"},
		ExemptTablesCause(engine.ExemptReasonLeadingUnderscore))
	assert.Equal(t, ExemptCause{Text: "kept because their names mark them as archives"},
		ExemptTablesCause(engine.ExemptReasonArchiveNaming))
	assert.Equal(t, ExemptCause{Text: "left in place", Unrecognized: "retention policy"},
		ExemptTablesCause("retention policy"),
		"a reason SchemaBot has no wording for is still shown, after a statement that stays true")
}

// The way forward names the directory the reader can restore. A namespace whose
// name carries the plan's environment came from a templated directory, so the
// sentence names the namespace instead of a directory nothing was called.
func TestUnmanagedNamespaceActionNamesTheDirectoryOrTheTemplate(t *testing.T) {
	plain := func(name string) string { return name }
	const rest = " to keep managing them, or keep it with only a schema.sql holding -- This namespace is empty. Add CREATE TABLE declarations here. to plan their drop."

	assert.Equal(t, "Restore ns85/"+rest, UnmanagedNamespaceAction("ns85", "development", plain))
	assert.Equal(t, "Restore ns85/"+rest, UnmanagedNamespaceAction("ns85", "", plain), "no known environment keeps the directory wording")
	assert.Equal(t, "Restore the schema directory that declared nsx_development"+rest, UnmanagedNamespaceAction("nsx_development", "development", plain))
	assert.Equal(t, "Restore nsx_development/"+rest, UnmanagedNamespaceAction("nsx_development", "staging", plain),
		"a name that does not carry this plan's environment is a plain directory")
}
