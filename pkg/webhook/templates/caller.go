package templates

import (
	"github.com/block/schemabot/pkg/caller"
	"github.com/block/schemabot/pkg/ui"
)

// maxCallerNameRunes bounds a person's name in a comment so a long
// caller-supplied subject cannot stretch a line or a table cell.
const maxCallerNameRunes = 64

// CallerMarkdown renders a stored caller for a pull request: the person, never
// the machine. A CLI caller reads "`jdoe` from the CLI", so the hostname the
// CLI recorded stays in the apply record and the logs, and a reader sees a name
// they know instead of "cli:jdoe@macbook.local". A GitHub caller and any other
// caller render as the name alone. A caller that names nobody renders as "",
// so the call site can leave the attribution out.
//
// The name is caller-supplied text, so it is written as an inline code span
// that it cannot break out of, which also keeps an "@" in it from notifying
// anyone.
func CallerMarkdown(storedCaller string) string {
	return CallerAttribution(storedCaller, ui.CodeSpan)
}

// CallerAttribution is the one wording every surface uses to say who acted:
// "the CLI" when a CLI caller names no one, "<name> from the CLI", or the name
// alone, and "" when the caller names nobody. markup sets the name for the
// surface, such as a code span in a comment or plain text in a table cell; it
// receives the name flattened to one line and clamped.
func CallerAttribution(storedCaller string, markup func(string) string) string {
	person, cli := caller.PersonOf(storedCaller)
	name := clampCallerName(person)
	switch {
	case cli && name == "":
		return "the CLI"
	case name == "":
		return ""
	case cli:
		return markup(name) + " from the CLI"
	default:
		return markup(name)
	}
}

// clampCallerName flattens a caller's name to one line and cuts it to
// maxCallerNameRunes, marking a cut with an ellipsis.
func clampCallerName(name string) string {
	name = flattenIdentifier(name)
	runes := []rune(name)
	if len(runes) <= maxCallerNameRunes {
		return name
	}
	return string(runes[:maxCallerNameRunes-1]) + "…"
}
