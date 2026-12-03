package postgres

import (
	"strings"

	"github.com/block/schemabot/pkg/engine"
)

// readableReason lays a blocked verdict's reason out as a surface does:
// each cause's headline, its steps numbered beneath it, and a blank line
// between causes, so a test reads the refusal the operator reads.
func readableReason(reason string) string {
	return strings.Join(engine.BlockedCauseTexts(engine.BlockedCauses(reason), "  "), "\n\n")
}
