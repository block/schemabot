package engine

import (
	"fmt"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"
)

// HiddenTableCleanupOption is a server-owned apply option that rechecks
// the write quiet period when a one-time hidden table drop executes.
const HiddenTableCleanupOption = "hidden_table_cleanup"

// NormalizeHiddenTableDrops validates exact hidden MySQL identifiers and returns
// the sorted set used when comparing a request with its reviewed plan.
func NormalizeHiddenTableDrops(names []string) ([]string, error) {
	if len(names) == 0 {
		return nil, nil
	}
	for _, name := range names {
		if !validHiddenTableName(name) {
			return nil, fmt.Errorf("--drop-hidden-tables requires exact table names beginning with _, got %q", name)
		}
	}
	if _, err := NewDroppedTables(names); err != nil {
		return nil, err
	}
	normalized := slices.Clone(names)
	slices.Sort(normalized)
	return slices.Compact(normalized), nil
}

func validHiddenTableName(name string) bool {
	if !strings.HasPrefix(name, "_") || !utf8.ValidString(name) || utf8.RuneCountInString(name) > 64 || strings.TrimSpace(name) != name {
		return false
	}
	// Dots and slashes are MySQL qualifier/path separators. The other
	// excluded characters either mark a pattern or delimit the CLI list.
	return !strings.ContainsAny(name, "./\\,*?[]%\x00") && strings.IndexFunc(name, unicode.IsControl) == -1
}
