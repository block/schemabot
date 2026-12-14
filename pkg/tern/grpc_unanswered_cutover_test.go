package tern

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

// A cutover call that ends with a dropped connection or a server error can
// follow a cutover the data plane already recorded, because its handler
// records the request before it answers and reports every later failure as an
// internal error. The request therefore stays pending with the loss stamped on
// it, and the next drive sends the cutover again and completes it, instead of
// telling the operator the cutover did not take effect.
func TestGRPCClient_CutoverCallThatLosesItsAnswerStaysPending(t *testing.T) {
	tests := []struct {
		name string
		code codes.Code
	}{
		{name: "call timed out", code: codes.DeadlineExceeded},
		{name: "data plane unavailable", code: codes.Unavailable},
		{name: "data plane server error", code: codes.Internal},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := &capturingTernServer{cutoverErr: status.Error(tt.code, "answer lost")}
			client, cleanup := testCapturingGRPCClient(t, server)
			defer cleanup()
			apply, applies, controlRequests := newParkedCutoverApply(client)

			err := client.processPendingCutoverControlRequest(t.Context(), apply, wholeApplyTaskScope())
			require.Error(t, err)
			assert.Contains(t, err.Error(), "outcome unknown, request left pending")
			assert.Equal(t, tt.code, status.Code(err))
			require.Len(t, controlRequests.requests, 1)
			assert.Equal(t, storage.ControlRequestPending, controlRequests.requests[0].Status)
			assert.Empty(t, controlRequests.requests[0].ErrorMessage)
			since, err := controlRequests.requests[0].CutoverOutcomeUnknownSince(0)
			require.NoError(t, err)
			assert.False(t, since.IsZero(), "the first lost answer is stamped on the request")
			assert.Equal(t, state.Apply.CuttingOver, applies.apply.State, "the stored apply is not restored while the cutover may be running")

			server.mu.Lock()
			server.cutoverErr = nil
			server.cutoverAccepted = true
			server.cutoverApplyID = ""
			server.mu.Unlock()
			require.NoError(t, client.processPendingCutoverControlRequest(t.Context(), apply, wholeApplyTaskScope()))
			assert.Equal(t, "remote-cutover-not-accepted", server.getCutoverApplyID(), "the next drive sends the cutover again")
			assert.Equal(t, storage.ControlRequestCompleted, controlRequests.requests[0].Status)
		})
	}
}

// A data plane that stays unreachable does not hold the cutover request
// pending forever. Once the loss has been stamped for the whole window the
// request fails as unconfirmed and the stored apply returns to the state a
// cutover can be commanded from, so the operator can run it again.
func TestGRPCClient_CutoverCallThatStaysUnansweredSettlesAfterTheWindow(t *testing.T) {
	server := &capturingTernServer{cutoverErr: status.Error(codes.Unavailable, "answer lost")}
	client, cleanup := testCapturingGRPCClient(t, server)
	defer cleanup()
	apply, applies, controlRequests := newParkedCutoverApply(client)
	metadata, err := controlRequests.requests[0].WithCutoverOutcomeUnknownSince(0, time.Now().Add(-cutoverOutcomeUnknownWindow-time.Minute))
	require.NoError(t, err)
	controlRequests.requests[0].Metadata = metadata

	err = client.processPendingCutoverControlRequest(t.Context(), apply, wholeApplyTaskScope())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "could not confirm the cutover")
	require.Len(t, controlRequests.requests, 1)
	assert.Equal(t, storage.ControlRequestFailed, controlRequests.requests[0].Status)
	assert.Equal(t, remoteCutoverOutcomeUnconfirmedMessage, controlRequests.requests[0].ErrorMessage)
	assert.Contains(t, controlRequests.requests[0].ErrorMessage, "the data plane did not answer")
	assert.Equal(t, state.Apply.WaitingForCutover, applies.apply.State)
}
