package engine

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// The note the engine builds from its heading is the note the predicate finds,
// whatever follows the heading, and no other note is.
func TestIsInvalidIndexRebuildNote(t *testing.T) {
	heading := InvalidIndexRebuildNoteHeading("`public`.`idx_orders_status`")

	assert.Equal(t, "Rebuilds invalid index `public`.`idx_orders_status`:", heading)
	assert.True(t, IsInvalidIndexRebuildNote(heading))
	assert.True(t, IsInvalidIndexRebuildNote(heading+"\nOnce no build is running on it, the apply drops the invalid copy and builds it again."))
	assert.False(t, IsInvalidIndexRebuildNote("Builds index `idx_orders_status` concurrently."))
	assert.False(t, IsInvalidIndexRebuildNote(""))
}
