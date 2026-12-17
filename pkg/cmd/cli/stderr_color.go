package cli

import (
	"os"

	"github.com/block/schemabot/pkg/ui"
)

// stderrColors reports whether the error and warning lines main writes take
// color: stderr is the stream they go to, so it is stderr's terminal, and
// NO_COLOR, that decide, whatever stdout is. A variable so a test can pin it.
var stderrColors = func() bool { return ui.SupportsColors(os.Stderr) }
