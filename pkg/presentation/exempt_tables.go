package presentation

import "github.com/block/schemabot/pkg/engine"

// ExemptTablesListLimit is how many of a namespace's exempt tables a plan
// disclosure names. A target can hold thousands of tables a naming convention
// skips, such as archive tables partition rotation creates, and naming every
// one would push the plan comment past GitHub's size limit and replace the
// whole plan with a notice. The count is always stated in full.
const ExemptTablesListLimit = 50

// ExemptTableNames returns the exempt tables a disclosure names and how many
// it leaves out, so the PR comment and the CLI list the same names.
func ExemptTableNames(tables []string) (shown []string, more int) {
	if len(tables) <= ExemptTablesListLimit {
		return tables, 0
	}
	return tables[:ExemptTablesListLimit], len(tables) - ExemptTablesListLimit
}

// ExemptCause says why a plan left a namespace's undeclared live tables in
// place, worded to follow "Tables in <namespace>", so the PR comment and the
// CLI give the same reason in the same words.
type ExemptCause struct {
	// Text is the reason as prose, such as "skipped for their leading
	// underscore".
	Text string

	// Setting is the configuration key Text ends with, for the surface to
	// format as code. Empty when no setting caused the exemption.
	Setting string

	// Unrecognized carries the engine's own reason when SchemaBot has no
	// wording for it, for the surface to show after Text. Empty otherwise.
	Unrecognized string
}

// ExemptTablesCause returns the wording for an engine's exemption reason.
func ExemptTablesCause(reason string) ExemptCause {
	switch reason {
	case engine.ExemptReasonIgnoreTables:
		return ExemptCause{Text: "excluded from this plan by", Setting: "ignore_tables"}
	case engine.ExemptReasonLeadingUnderscore:
		return ExemptCause{Text: "skipped for their leading underscore"}
	case engine.ExemptReasonArchiveNaming:
		return ExemptCause{Text: "kept because their names mark them as archives"}
	default:
		return ExemptCause{Text: "left in place", Unrecognized: reason}
	}
}
