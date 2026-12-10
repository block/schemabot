package presentation

import (
	"fmt"
	"strconv"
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

// ExemptNamespacesListLimit is how many namespaces a shared disclosure names
// before it counts the rest. A sharded database can hold dozens of namespaces
// that all exempt the same table, and naming each one would rebuild the wall
// the shared line replaces.
const ExemptNamespacesListLimit = 3

// GroupExemptNamespaces gathers the namespaces that exempt the same tables for
// the same reason, in the order the plan reported them, so a sharded database
// whose every shard holds the same ignored table discloses it on one line
// rather than one per shard. A namespace SchemaBot no longer manages keeps its
// own line, since that line ends with the way forward for that namespace.
func GroupExemptNamespaces[T any](groups []T, exemption func(T) (reason string, tables []string)) [][]T {
	var runs [][]T
	index := make(map[string]int)
	for _, group := range groups {
		reason, tables := exemption(group)
		if reason == engine.ExemptReasonUnmanagedNamespace {
			runs = append(runs, []T{group})
			continue
		}
		// Each part is quoted, so no table name can make two different
		// exemptions share a key: ["p\x00q"] and ["p", "q"], or [] and [""],
		// stay apart.
		var key strings.Builder
		key.WriteString(strconv.Quote(reason))
		for _, table := range tables {
			key.WriteByte(' ')
			key.WriteString(strconv.Quote(table))
		}
		if i, ok := index[key.String()]; ok {
			runs[i] = append(runs[i], group)
			continue
		}
		index[key.String()] = len(runs)
		runs = append(runs, []T{group})
	}
	return runs
}

// ExemptNamespacesLabel names the namespaces a disclosure covers, worded to
// follow "Tables in": one namespace by name, several by their count, the first
// few names, and how many more. code formats each name for the surface. When
// the label counts names it leaves out, the surface lists every namespace
// beneath the line (see ExemptNamespacesUnnamed), so a reviewer can still
// check any one of them.
func ExemptNamespacesLabel(namespaces []string, code func(string) string) string {
	if len(namespaces) == 1 {
		return code(namespaces[0])
	}
	shown := namespaces
	if len(shown) > ExemptNamespacesListLimit {
		shown = shown[:ExemptNamespacesListLimit]
	}
	names := make([]string, len(shown))
	for i, ns := range shown {
		names[i] = code(ns)
	}
	list := strings.Join(names, ", ")
	if more := len(namespaces) - len(shown); more > 0 {
		list += fmt.Sprintf(", and %d more", more)
	}
	return fmt.Sprintf("%d namespaces (%s)", len(namespaces), list)
}

// ExemptNamespacesUnnamed reports whether ExemptNamespacesLabel leaves some of
// these namespaces unnamed, so the surface must list them all.
func ExemptNamespacesUnnamed(namespaces []string) bool {
	return len(namespaces) > ExemptNamespacesListLimit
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
