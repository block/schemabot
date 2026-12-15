package commands

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/cmd/internal/usermsg"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

// A cutover the apply refused puts the apply back to waiting for cutover with
// the request marked failed. The watch must not call that cutover done. It ends
// with the reason the apply gave and the command that asks again, in the
// environment the progress response names when the command named none.
func TestWatchAfterCutover_RefusedCutoverReportsWhyItDidNotRun(t *testing.T) {
	waiting := state.ApplyOperation.WaitingForCutover
	refused := twoDeploymentRollout(state.Apply.WaitingForCutover, waiting, waiting)
	refused.ControlRequests = []apitypes.ControlRequestOutcome{{
		Operation:    string(storage.ControlOperationCutover),
		Status:       string(storage.ControlRequestFailed),
		Revision:     1,
		ErrorMessage: "the cutover was refused: a replica is lagging.",
	}}
	poller, _ := scriptedPoller(t,
		pollStep{progress: withCutoverRequest(twoDeploymentRollout(state.Apply.WaitingForCutover, waiting, waiting), storage.ControlRequestPending)},
		pollStep{progress: refused},
	)

	var err error
	out := stripANSI(captureOutput(t, func() {
		err = watchAfterCutover(poller, nil)
	}))

	require.Error(t, err)
	message, ok := usermsg.Of(err)
	require.True(t, ok, "the failure must carry its own operator message")
	assert.Equal(t, "cutover did not run: the cutover was refused: a replica is lagging. To try again, run 'schemabot cutover "+scriptedApplyID+" -e staging'.", message)
	assert.NotContains(t, out, "To run the cutover for")
}
