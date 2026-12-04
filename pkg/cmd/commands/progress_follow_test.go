package commands

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/state"
)

// An operator at a terminal who runs progress gets the interactive watcher on
// the schema change they named, with its control keys on.
func TestProgressCmdOpensTheWatcherAtATerminal(t *testing.T) {
	watches := stubControlWatch(t)
	server, _ := serveControlTestStub(t, controlTestStub{applyState: state.Apply.Running})

	cmd := ProgressCmd{ControlFlags: controlTestFlags(), Watch: true}
	_, err := runControlCmd(server.URL, withCommandContext(t, cmd.Run))
	require.NoError(t, err)
	assertWatchedOnce(t, server.URL, *watches)
}

// An agent or CI job has no terminal for the watcher, so progress follows the
// schema change as log lines and exits once it has settled, rather than
// failing to open a TTY.
func TestProgressCmdFollowsAsLogLinesWithoutATerminal(t *testing.T) {
	watches := stubControlWatch(t)
	stubNoTerminal(t)
	server, _ := serveControlTestStub(t, controlTestStub{applyState: state.Apply.Completed})

	cmd := ProgressCmd{ControlFlags: controlTestFlags(), Watch: true}
	out, err := runControlCmd(server.URL, withCommandContext(t, cmd.Run))
	require.NoError(t, err)
	assert.Empty(t, *watches, "the interactive watcher needs a terminal")
	assert.Contains(t, out, "Apply started apply_id="+controlTestApplyID+"\n")
	assert.Contains(t, out, `Apply completed tables="0/0 succeeded"`, "an apply already finished at the first poll recorded no times, so no duration is measured")
}
