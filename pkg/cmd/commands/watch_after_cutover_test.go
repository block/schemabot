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
	assert.Equal(t, "cutover request failed. The cutover was refused: a replica is lagging. To try again, run 'schemabot cutover "+scriptedApplyID+" -e staging'.", message)
	assert.NotContains(t, out, "To run the cutover for")
}

// A cutover request completes when the engine accepts the cutover, before the
// deployment's own state moves, so one poll can show the apply waiting for
// cutover with the request completed while the swap has not run. The watch
// keeps following that deployment until it leaves waiting for cutover, with or
// without a read from before the request.
func TestWatchAfterCutover_AcceptedCutoverThatHasNotRunKeepsTheWatch(t *testing.T) {
	waiting, cutting, completed := state.ApplyOperation.WaitingForCutover, state.ApplyOperation.CuttingOver, state.ApplyOperation.Completed
	rollout := func(applyState, us, eu string, request storage.ControlRequestStatus) pollStep {
		return pollStep{progress: withCutoverRequest(twoDeploymentRollout(applyState, us, eu), request)}
	}
	for name, before := range map[string]*apitypes.ProgressResponse{
		"read before the request": twoDeploymentRollout(state.Apply.WaitingForCutover, waiting, waiting),
		"no read before":          nil,
	} {
		t.Run(name, func(t *testing.T) {
			poller, waits := scriptedPoller(t,
				rollout(state.Apply.WaitingForCutover, waiting, waiting, storage.ControlRequestPending),
				rollout(state.Apply.WaitingForCutover, waiting, waiting, storage.ControlRequestCompleted),
				rollout(state.Apply.CuttingOver, cutting, waiting, storage.ControlRequestCompleted),
				rollout(state.Apply.WaitingForCutover, completed, waiting, storage.ControlRequestCompleted),
			)
			poller.environment = "staging"

			var err error
			out := stripANSI(captureOutput(t, func() {
				err = watchAfterCutover(poller, before)
			}))

			require.NoError(t, err)
			assert.Len(t, *waits, 3, "the watch follows us until its cutover has run")
			assert.Equal(t, "\nTo run the cutover for eu:\n  schemabot cutover "+scriptedApplyID+" -e staging\n", out)
		})
	}
}

// The cutover request row is re-armed for every later cutover, so a refusal at
// a later revision than the one this watch saw pending belongs to a cutover
// someone else asked for. The watch does not report it as its own.
func TestWatchAfterCutover_AnotherOperatorsRefusalIsNotThisCutovers(t *testing.T) {
	waiting, cutting := state.ApplyOperation.WaitingForCutover, state.ApplyOperation.CuttingOver
	pending := withCutoverRequest(twoDeploymentRollout(state.Apply.WaitingForCutover, waiting, waiting), storage.ControlRequestPending)
	refusedLater := twoDeploymentRollout(state.Apply.WaitingForCutover, waiting, waiting)
	refusedLater.ControlRequests = []apitypes.ControlRequestOutcome{{
		Operation:    string(storage.ControlOperationCutover),
		Status:       string(storage.ControlRequestFailed),
		Revision:     2,
		ErrorMessage: "a replica is lagging",
	}}
	poller, waits := scriptedPoller(t,
		pollStep{progress: pending},
		pollStep{progress: refusedLater},
		pollStep{progress: twoDeploymentRollout(state.Apply.CuttingOver, cutting, waiting)},
		pollStep{state: state.Apply.Completed},
	)

	var err error
	captureOutput(t, func() {
		err = watchAfterCutover(poller, nil)
	})

	require.NoError(t, err)
	assert.Len(t, *waits, 3, "the watch keeps following its own cutover past the other refusal")
}

// A failed request already stored before this cutover was asked for belongs
// to an earlier cutover, even when the first poll reads it before the new
// request is armed. The watch keeps following its own cutover.
func TestWatchAfterCutover_RefusalStoredBeforeTheRequestIsNotThisCutovers(t *testing.T) {
	waiting, cutting := state.ApplyOperation.WaitingForCutover, state.ApplyOperation.CuttingOver
	earlier := func() *apitypes.ProgressResponse {
		return withFailedCutoverRequest(twoDeploymentRollout(state.Apply.WaitingForCutover, waiting, waiting), 1, "a replica is lagging")
	}
	poller, waits := scriptedPoller(t,
		pollStep{progress: earlier()},
		pollStep{progress: twoDeploymentRollout(state.Apply.CuttingOver, cutting, waiting)},
		pollStep{state: state.Apply.Completed},
	)

	var err error
	captureOutput(t, func() {
		err = watchAfterCutover(poller, earlier())
	})

	require.NoError(t, err)
	assert.Len(t, *waits, 2, "the watch follows its cutover past the earlier refusal")
}

// A failed request is a refusal only once the apply is back to waiting for
// cutover. While the apply is still cutting over, the watch keeps following.
func TestWatchAfterCutover_FailedRequestWhileCuttingOverIsNotARefusal(t *testing.T) {
	waiting, cutting := state.ApplyOperation.WaitingForCutover, state.ApplyOperation.CuttingOver
	poller, waits := scriptedPoller(t,
		pollStep{progress: withFailedCutoverRequest(twoDeploymentRollout(state.Apply.CuttingOver, cutting, waiting), 1, "a replica is lagging")},
		pollStep{state: state.Apply.Completed},
	)

	var err error
	captureOutput(t, func() {
		err = watchAfterCutover(poller, nil)
	})

	require.NoError(t, err)
	assert.Len(t, *waits, 1, "the watch keeps following the cutover in progress")
}
