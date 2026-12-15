package templates

import (
	"fmt"
	"time"

	"github.com/block/schemabot/pkg/ui"
)

// QuarantinedCopy is what a summary tells the reader about a dropped table
// whose rows the deployment kept in pending drops: the drop ID to restore it
// by, and when its copy expires. A table dropped on several targets or shards
// has a copy on each, so ExpiresAt is the earliest of them, and zero when any
// copy's expiry is unknown, since that copy may go first.
type QuarantinedCopy struct {
	DropID    string
	ExpiresAt time.Time
}

// quarantineNote is the one line under a dropped table's statement in a
// summary that says its rows are kept, or "" for a table with no kept copy.
func quarantineNote(q *QuarantinedCopy) string {
	if q == nil {
		return ""
	}
	note := "Kept in quarantine"
	if !q.ExpiresAt.IsZero() {
		note += " until " + q.ExpiresAt.UTC().Format("2006-01-02 15:04 UTC")
	}
	if q.DropID != "" {
		note += " (" + ui.CodeSpan(q.DropID) + ")"
	}
	return fmt.Sprintf("_%s._\n", note)
}
