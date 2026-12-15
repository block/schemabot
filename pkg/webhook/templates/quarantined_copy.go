package templates

import (
	"strings"
	"time"

	"github.com/block/schemabot/pkg/ui"
)

// QuarantinedCopy is what a summary tells the reader about a dropped table
// whose rows the deployment kept in pending drops: the drop ID to restore it
// by, when its copy expires, and the environment to name in the commands. A
// table dropped on several targets or shards has a copy on each, so ExpiresAt
// is the earliest of them, and zero when any copy's expiry is unknown, since
// that copy may go first. DropID is empty when the copies were kept under
// more than one drop, since no one restore brings them all back.
type QuarantinedCopy struct {
	DropID      string
	ExpiresAt   time.Time
	Environment string
}

// quarantineNote is the one line under a dropped table's statement in a
// summary that says its rows are kept and how to get them back, or "" for a
// table with no kept copy. What it cannot name, the drop ID or the expiry, it
// points to `schemabot pending-drops` for.
func quarantineNote(q *QuarantinedCopy) string {
	if q == nil {
		return ""
	}
	env := ""
	if q.Environment != "" {
		env = " -e " + q.Environment
	}
	list := ui.CodeSpan("schemabot pending-drops" + env)
	var note strings.Builder
	note.WriteString("Kept in quarantine")
	if !q.ExpiresAt.IsZero() {
		note.WriteString(" until " + ui.FormatUTCMinute(q.ExpiresAt))
	}
	note.WriteString(". ")
	switch {
	case q.DropID == "" && q.ExpiresAt.IsZero():
		note.WriteString("Find its drop ID and expiry with " + list)
	case q.DropID == "":
		note.WriteString("Find its drop ID with " + list)
	default:
		note.WriteString("Restore it with " + ui.CodeSpan("schemabot pending-drops restore "+q.DropID+env))
		if q.ExpiresAt.IsZero() {
			note.WriteString(", and find its expiry with " + list)
		}
	}
	return "_" + note.String() + "._\n"
}
