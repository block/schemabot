package templates

import (
	"os"
	"testing"

	"github.com/block/schemabot/pkg/ui"
)

// TestMain pins hyperlink emission off and colors on, so rendering tests are
// deterministic regardless of whether the test binary's stdout is a terminal,
// and an assertion on where an escape goes checks the escape rather than an
// empty string. Tests that exercise the other path set it explicitly and
// restore it.
func TestMain(m *testing.M) {
	ui.Hyperlinks = false
	ui.Colors = true
	os.Exit(m.Run())
}
