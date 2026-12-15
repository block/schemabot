package templates

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

// A summary lists each dropped table the quarantine kept with its drop ID and
// when its copy expires. A table copied to several targets gives the first
// expiry and how many copies there are, and a copy that reported no expiry or
// no drop ID says so instead of leaving the cell blank.
func TestRenderQuarantinedTablesListsEachDrop(t *testing.T) {
	expires := time.Date(2026, 12, 22, 9, 0, 0, 0, time.UTC)
	out := RenderQuarantinedTables([]QuarantinedTable{
		{Namespace: "shop", Table: "orders", DropID: "drop-3e9b0c7d21a4f586", ExpiresAt: expires, Copies: 1},
		{Namespace: "shop", Table: "refunds", DropID: "drop-71adcac109024ea1", ExpiresAt: expires, Copies: 3},
		{Table: "sessions", Copies: 1},
	})
	assert.Equal(t, ""+
		"\n**The dropped tables are kept in quarantine.** Their rows can be restored until each copy expires.\n\n"+
		"| Table | Drop ID | Expires |\n|-------|---------|---------|\n"+
		"| `shop.orders` | `drop-3e9b0c7d21a4f586` | 2026-12-22 09:00 UTC |\n"+
		"| `shop.refunds` | `drop-71adcac109024ea1` | 2026-12-22 09:00 UTC, the first of 3 copies |\n"+
		"| `sessions` | not recorded | not reported |\n", out)

	assert.Contains(t, RenderQuarantinedTables([]QuarantinedTable{{Namespace: "shop", Table: "orders", Copies: 1}}),
		"**The dropped table is kept in quarantine.** Its rows can be restored until its copy expires.")
	assert.Empty(t, RenderQuarantinedTables(nil))
}

// A schema change that drops more tables than the summary lists names how
// many it left out, so the comment stays within GitHub's size limit.
func TestRenderQuarantinedTablesBoundsTheList(t *testing.T) {
	tables := make([]QuarantinedTable, maxQuarantinedTableRows+3)
	for i := range tables {
		tables[i] = QuarantinedTable{Namespace: "shop", Table: fmt.Sprintf("t%02d", i), Copies: 1}
	}
	out := RenderQuarantinedTables(tables)
	assert.Equal(t, maxQuarantinedTableRows, strings.Count(out, "| `shop.t"))
	assert.Contains(t, out, "\n_3 more dropped tables kept in quarantine._\n")
}
