package commands

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/cmd/internal/usermsg"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

// followAfterCutover runs the watch that follows a cutover request and returns
// what it printed without color codes, and how it ended.
func followAfterCutover(t *testing.T, poller *progressPoller) (string, error) {
	t.Helper()
	var err error
	out := stripANSI(captureOutput(t, func() {
		err = watchAfterCutover(poller)
	}))
	return out, err
}

// When a rollout runs one cutover per command, the apply returns to waiting for
// an operator after each deployment, and the watch names the command for the
// next step rather than polling in silence. It ends there only once the cutover
// request has completed: polls before the apply acts on the request still show
// waiting for cutover, and a response that carries no request says nothing. In
// the revert window the watch names its commands once and keeps waiting.
func TestWatchAfterCutover_NamesTheNextStepWhereTheApplyWaits(t *testing.T) {
	pending := string(storage.ControlRequestPending)
	completed := string(storage.ControlRequestCompleted)
	apply := " " + scriptedApplyID + " -e staging\n"

	tests := []struct {
		name      string
		steps     []pollStep
		wantWaits int
		// wantTexts is each text the output carries, and how many times.
		wantTexts map[string]int
	}{
		{
			name: "cutover done, next cutover waiting",
			steps: []pollStep{
				{state: state.Apply.WaitingForCutover, cutoverRequest: pending},
				{state: state.Apply.CuttingOver, cutoverRequest: pending},
				{state: state.Apply.WaitingForCutover, cutoverRequest: completed},
			},
			wantWaits: 2,
			wantTexts: map[string]int{
				"This cutover is done. The schema change is waiting for its next cutover.\n": 1,
				"To run the next cutover:\n  schemabot cutover" + apply:                      1,
			},
		},
		{
			name: "no cutover request reported yet",
			steps: []pollStep{
				{state: state.Apply.WaitingForCutover},
				{state: state.Apply.WaitingForCutover, cutoverRequest: completed},
			},
			wantWaits: 1,
			wantTexts: map[string]int{"This cutover is done.": 1},
		},
		{
			name: "next deployment waiting for its deploy",
			steps: []pollStep{
				{state: state.Apply.CuttingOver},
				{state: state.Apply.WaitingForDeploy},
			},
			wantWaits: 1,
			wantTexts: map[string]int{
				"This schema change is waiting for its next deploy.\n": 1,
				"To deploy it:\n  schemabot start" + apply:             1,
			},
		},
		{
			name: "revert window",
			steps: []pollStep{
				{state: state.Apply.CuttingOver},
				{state: state.Apply.RevertWindow},
				{state: state.Apply.RevertWindow},
				{state: state.Apply.Completed},
			},
			wantWaits: 3,
			wantTexts: map[string]int{
				"The revert window is open.":                                                           1,
				"To undo the schema change:\n  schemabot revert" + apply:                               1,
				"To keep the schema change and close the window now:\n  schemabot skip-revert" + apply: 1,
				"✓ Complete": 1,
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			poller, waits := scriptedPoller(t, tc.steps...)

			out, err := followAfterCutover(t, poller)

			require.NoError(t, err)
			assert.Len(t, *waits, tc.wantWaits)
			for text, count := range tc.wantTexts {
				assert.Equal(t, count, strings.Count(out, text), "%q in %q", text, out)
			}
		})
	}
}

// A cutover the apply refused puts the apply back to waiting for cutover with
// the request marked failed. The watch must not call that cutover done. It ends
// with the reason the apply gave and the command that asks again.
func TestWatchAfterCutover_RefusedCutoverReportsWhyItDidNotRun(t *testing.T) {
	poller, _ := scriptedPoller(t,
		pollStep{state: state.Apply.CuttingOver, cutoverRequest: string(storage.ControlRequestPending)},
		pollStep{
			state:          state.Apply.WaitingForCutover,
			cutoverRequest: string(storage.ControlRequestFailed),
			cutoverError:   "the cutover was refused: a replica is lagging.",
		},
	)

	out, err := followAfterCutover(t, poller)

	require.Error(t, err)
	message, ok := usermsg.Of(err)
	require.True(t, ok, "the failure must carry its own operator message")
	assert.Equal(t, "cutover did not run: the cutover was refused: a replica is lagging. To try again, run 'schemabot cutover "+scriptedApplyID+" -e staging'.", message)
	assert.NotContains(t, out, "This cutover is done")
}
