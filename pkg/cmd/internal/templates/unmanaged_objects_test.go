package templates

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/block/schemabot/pkg/apitypes"
)

// The objects a pull leaves out are summarized one line per kind, in the
// order the pull listed the kinds, with the kind pluralized for its count and
// only the first names of a long list spelled out.
// Kinds and names come from the database catalog, so a name holding a
// terminal escape or a bidi override is printed without it: it can neither
// redraw the terminal nor make another name read as the listed one.
func TestUnmanagedObjectLines_StripsControlText(t *testing.T) {
	lines := UnmanagedObjectLines([]apitypes.UnmanagedObject{
		{Kind: "view", Name: "a\x1b[2Jb"},
		{Kind: "view", Name: "c\u202ed"},
	})
	assert.Equal(t, []string{"2 views: ab, cd"}, lines)
}

func TestUnmanagedObjectLines_GroupsByKind(t *testing.T) {
	objects := []apitypes.UnmanagedObject{
		{Kind: "function", Name: "touch_updated_at"},
		{Kind: "partition", Name: "events_2026_11"},
		{Kind: "partition", Name: "events_2026_12"},
		{Kind: "operator family", Name: "ops_a"},
		{Kind: "operator family", Name: "ops_b"},
		{Kind: "operator class", Name: "cls_a"},
		{Kind: "operator class", Name: "cls_b"},
		{Kind: "statistics", Name: "s1"},
		{Kind: "statistics", Name: "s2"},
	}
	for i := 1; i <= 7; i++ {
		objects = append(objects, apitypes.UnmanagedObject{Kind: "view", Name: "v" + string(rune('0'+i))})
	}

	assert.Equal(t, []string{
		"1 function: touch_updated_at",
		"2 partitions: events_2026_11, events_2026_12",
		"2 operator families: ops_a, ops_b",
		"2 operator classes: cls_a, cls_b",
		"2 statistics: s1, s2",
		"7 views: v1, v2, v3, v4, v5 and 2 more",
	}, UnmanagedObjectLines(objects))
}

// A pull names the namespace's objects that schema files don't declare under
// the namespace's tables, as SQL comments so the output stays executable. A
// namespace with none prints no such section.
func TestWritePullSchema_NamesUnmanagedObjects(t *testing.T) {
	setColors(t, false)
	out := captureStdout(t, func() {
		WritePullSchema(&apitypes.PullSchemaResponse{
			Database:   "orders-db",
			Type:       "postgres",
			TableCount: 1,
			Namespaces: map[string]*apitypes.PulledNamespace{
				"app": {
					Tables: map[string]string{"orders": "CREATE TABLE orders (id bigint NOT NULL);\n"},
					UnmanagedObjects: []apitypes.UnmanagedObject{
						{Kind: "view", Name: "open_orders"},
						{Kind: "trigger", Name: "orders_touch on orders"},
					},
				},
			},
		})
	})

	assert.Contains(t, out, "-- ⚠️ Not in the output: 2 objects schema files don't declare. A database built from these files won't have them:\n--   1 view: open_orders\n--   1 trigger: orders_touch on orders\n")

	out = captureStdout(t, func() {
		WritePullSchema(&apitypes.PullSchemaResponse{
			Database:   "orders-db",
			Type:       "postgres",
			TableCount: 1,
			Namespaces: map[string]*apitypes.PulledNamespace{
				"app": {Tables: map[string]string{"orders": "CREATE TABLE orders (id bigint NOT NULL);\n"}},
			},
		})
	})
	assert.NotContains(t, out, "Not in the output")
}

// An object name can hold a newline, which ends a SQL comment. The name's
// every line stays commented, so replaying the pull output never runs text
// from a catalog name. A carriage return, which also ends a comment, is
// stripped with the other control characters.
func TestWritePullSchema_KeepsAnObjectNameInsideTheComment(t *testing.T) {
	setColors(t, false)
	out := captureStdout(t, func() {
		WritePullSchema(&apitypes.PullSchemaResponse{
			Database:   "orders-db",
			Type:       "postgres",
			TableCount: 1,
			Namespaces: map[string]*apitypes.PulledNamespace{
				"app": {
					Tables:           map[string]string{"orders": "CREATE TABLE orders (id bigint NOT NULL);\n"},
					UnmanagedObjects: []apitypes.UnmanagedObject{{Kind: "view", Name: "report\nSELECT 123; --"}, {Kind: "view", Name: "audit\rSELECT 456; --"}},
				},
			},
		})
	})

	assert.Contains(t, out, "--   2 views: report\n--   SELECT 123; --, auditSELECT 456; --\n")
	assert.NotContains(t, out, "\r")
}
