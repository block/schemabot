package templates

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/block/schemabot/pkg/ui"
)

// SetPreviewMode pins both clocks to the preview time, and the function it
// returns puts back the clocks that were there before.
func TestSetPreviewModeRestoresTheClocks(t *testing.T) {
	sentinel := time.Date(2001, 2, 3, 4, 5, 6, 0, time.UTC)
	prevNow, prevUINow := nowFunc, ui.NowFunc
	t.Cleanup(func() { nowFunc, ui.NowFunc = prevNow, prevUINow })
	nowFunc = func() time.Time { return sentinel }
	ui.NowFunc = func() time.Time { return sentinel }

	restore := SetPreviewMode()
	assert.Equal(t, previewTime, nowFunc())
	assert.Equal(t, previewTime, ui.NowFunc())

	restore()
	assert.Equal(t, sentinel, nowFunc())
	assert.Equal(t, sentinel, ui.NowFunc())
}
