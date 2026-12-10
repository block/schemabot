package templates

import (
	"github.com/block/schemabot/pkg/glyph"
	"github.com/block/schemabot/pkg/ui"
)

// RenderCommandWaitingForQuotaReset renders the note that a PR comment command
// is waiting because SchemaBot is holding back its remaining GitHub API quota
// for check runs, and that SchemaBot runs it again after the quota resets, so
// the author has nothing to do. commandName is the command as the author
// typed it, environment is empty for a command that names none, and resetTime
// is the reset already formatted for the PR, such as "15:05 UTC".
func RenderCommandWaitingForQuotaReset(commandName, environment, resetTime string) string {
	command := ui.CodeSpan(commandName)
	if environment != "" {
		command += " for " + ui.CodeSpan(environment)
	}
	return glyph.Info + " " + command + " is waiting: SchemaBot is holding back its remaining GitHub API quota for check runs. " +
		"It will retry after the quota resets at " + resetTime + ", so there is nothing to do."
}
