package ui

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// A failed table's row carries a red bar only when its copy moved, so a table
// a preflight check rejected never reads as a copy that started and stalled.
func TestFailedRowCopyBar(t *testing.T) {
	assert.Empty(t, FailedRowCopyBar(0, 0), "no row copied")
	assert.Equal(t, ProgressBarFailed(40), FailedRowCopyBar(40, 4000))
	assert.Equal(t, ProgressBarFailed(RowCopyDisplayPercent(0, 10)), FailedRowCopyBar(0, 10),
		"rows copied below one percent still show the copy started")
}
