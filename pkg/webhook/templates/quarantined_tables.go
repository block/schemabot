package templates

import (
	"fmt"
	"strings"
	"time"

	"github.com/block/schemabot/pkg/ui"
)

// maxQuarantinedTableRows bounds the quarantined tables a summary lists, so a
// schema change that drops many tables cannot push the rest of the summary
// past GitHub's comment size limit.
const maxQuarantinedTableRows = 20

// QuarantinedTable is a table a schema change dropped whose rows the pending
// drops quarantine keeps until its copy expires.
type QuarantinedTable struct {
	Namespace string
	Table     string
	// DropID names the drop. It is empty for a copy whose schema change named
	// no apply to derive one from.
	DropID string
	// ExpiresAt is when the first of the table's copies expires, or zero when
	// no copy reported an expiry.
	ExpiresAt time.Time
	// Copies is how many copies hold the table's rows: one per target the
	// drop ran on.
	Copies int
}

// RenderQuarantinedTables renders the section of a PR summary that lists each
// dropped table the pending drops quarantine kept, with its drop ID and when
// its copy expires. A copy that landed stays whatever happens to the apply
// afterwards, so the section belongs on every terminal summary. The summary is
// posted once and not refreshed, so it reads as of when it was posted. It
// renders nothing when the schema change quarantined nothing.
func RenderQuarantinedTables(tables []QuarantinedTable) string {
	if len(tables) == 0 {
		return ""
	}
	var sb strings.Builder
	if len(tables) == 1 {
		sb.WriteString("\n**The dropped table is kept in quarantine.** Its rows can be restored until its copy expires.\n\n")
	} else {
		sb.WriteString("\n**The dropped tables are kept in quarantine.** Their rows can be restored until each copy expires.\n\n")
	}
	sb.WriteString("| Table | Drop ID | Expires |\n|-------|---------|---------|\n")
	shown := tables
	if len(shown) > maxQuarantinedTableRows {
		shown = shown[:maxQuarantinedTableRows]
	}
	for _, t := range shown {
		fmt.Fprintf(&sb, "| %s | %s | %s |\n", quarantinedTableName(t), quarantinedDropID(t), quarantinedExpiry(t))
	}
	if hidden := len(tables) - len(shown); hidden > 0 {
		fmt.Fprintf(&sb, "\n_%d more dropped %s kept in quarantine._\n", hidden, pluralize("table", hidden))
	}
	return sb.String()
}

func quarantinedTableName(t QuarantinedTable) string {
	if t.Namespace == "" {
		return ui.CodeSpan(t.Table)
	}
	return ui.CodeSpan(t.Namespace + "." + t.Table)
}

func quarantinedDropID(t QuarantinedTable) string {
	if t.DropID == "" {
		return "not recorded"
	}
	return ui.CodeSpan(t.DropID)
}

// quarantinedExpiry says when the table's copy expires. A table copied to
// several targets gives the first expiry, since that is when its rows start
// to go.
func quarantinedExpiry(t QuarantinedTable) string {
	if t.ExpiresAt.IsZero() {
		return "not reported"
	}
	at := t.ExpiresAt.UTC().Format("2006-01-02 15:04 UTC")
	if t.Copies > 1 {
		return fmt.Sprintf("%s, the first of %d copies", at, t.Copies)
	}
	return at
}
