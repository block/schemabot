package presentation

import (
	"fmt"
	"strings"

	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/schema"
)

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

	// UnmanagedNamespace is set when the tables belong to a namespace SchemaBot
	// managed and the schema files no longer include. The surface follows the
	// table list with UnmanagedNamespaceAction.
	UnmanagedNamespace bool
}

// ExemptTablesCause returns the wording for an engine's exemption reason.
func ExemptTablesCause(reason string) ExemptCause {
	switch reason {
	case engine.ExemptReasonIgnoreTables:
		return ExemptCause{Text: "excluded by", Setting: "ignore_tables"}
	case engine.ExemptReasonLeadingUnderscore:
		return ExemptCause{Text: "skipped for their leading underscore"}
	case engine.ExemptReasonArchiveNaming:
		return ExemptCause{Text: "kept because their names mark them as archives"}
	case engine.ExemptReasonUnmanagedNamespace:
		return ExemptCause{Text: "are no longer managed by SchemaBot (no schema directory)", UnmanagedNamespace: true}
	default:
		return ExemptCause{Text: "left in place", Unrecognized: reason}
	}
}

// UnmanagedNamespaceAction is the sentence that follows the tables of a
// namespace whose schema directory is gone: restore the directory to keep
// managing them, or keep it holding only the empty-namespace marker to plan
// their drop. code formats each file name and the marker line for the surface,
// so the PR comment sets them as code and the CLI leaves them plain.
//
// A namespace whose name carries the plan's environment is declared by a
// templated directory, not one named after it, so the sentence names the
// namespace rather than a directory that does not exist. environment is empty
// when the surface does not know it.
func UnmanagedNamespaceAction(namespace, environment string, code func(string) string) string {
	marker := strings.TrimSpace(schema.EmptyNamespaceDeclaration)
	directory := code(namespace + "/")
	if environment != "" && strings.Contains(namespace, environment) {
		directory = "the schema directory that declared " + code(namespace)
	}
	return fmt.Sprintf("Restore %s to keep managing them, or keep it with only a %s holding %s to plan their drop.",
		directory, code("schema.sql"), code(marker))
}
