package tern

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/block/spirit/pkg/utils"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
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
	assert.Contains(t, controlRequests.requests[0].ErrorMessage, "the data plane had not confirmed it")
	assert.Equal(t, state.Apply.WaitingForCutover, applies.apply.State)
	assert.Equal(t, []string{remoteCutoverOutcomeUnconfirmedMessage}, applyLogMessages(client, storage.LogLevelWarn),
		"the timeline says the outcome is unconfirmed, not that the cutover was refused")
}

// When the window closes but the write that restores the apply's state fails,
// the request is not failed over an apply still stored as cutting_over. It
// stays pending, and the drive ends with the write's error.
func TestGRPCClient_CutoverWindowCloseWithFailedRestoreKeepsTheRequestPending(t *testing.T) {
	server := &capturingTernServer{cutoverErr: status.Error(codes.Unavailable, "answer lost")}
	client, cleanup := testCapturingGRPCClient(t, server)
	defer cleanup()
	apply, applies, controlRequests := newParkedCutoverApply(client)
	ageCutoverOutcomeUnknown(t, controlRequests.requests[0], 0)
	applies.laterUpdateErr = errors.New("storage write unavailable")

	err := client.processPendingCutoverControlRequest(t.Context(), apply, wholeApplyTaskScope())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "storage write unavailable")
	assert.Equal(t, storage.ControlRequestPending, controlRequests.requests[0].Status)
	assert.Empty(t, applyLogMessages(client, storage.LogLevelWarn), "nothing claims the request was settled")
}

// The window closes on the command this drive evaluated. If the operator
// re-issued the cutover while the send was in flight, the row now carries a
// newer command, and that command stays pending for its own drive.
func TestGRPCClient_CutoverWindowCloseLeavesACommandReArmedDuringTheSend(t *testing.T) {
	server := &capturingTernServer{cutoverErr: status.Error(codes.Unavailable, "answer lost")}
	client, cleanup := testCapturingGRPCClient(t, server)
	defer cleanup()
	apply, _, controlRequests := newParkedCutoverApply(client)
	ageCutoverOutcomeUnknown(t, controlRequests.requests[0], 0)
	server.duringCutover = func() {
		controlRequests.requests[0].Revision++
		controlRequests.requests[0].Metadata = nil
	}

	err := client.processPendingCutoverControlRequest(t.Context(), apply, wholeApplyTaskScope())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "settled or re-armed by another command")
	assert.Equal(t, storage.ControlRequestPending, controlRequests.requests[0].Status, "the newer command is not failed")
	assert.Empty(t, controlRequests.requests[0].ErrorMessage)
	assert.Empty(t, applyLogMessages(client, storage.LogLevelWarn))
}

// The single-apply send carries the command id, so a re-send after a lost
// answer is the same command on the data plane. When the data plane's drive
// has meanwhile failed that cutover, the re-send is answered with the failure
// instead of re-arming the request, and the operator sees the reason (CO-2).
func TestGRPCClient_CutoverResendAfterALostAnswerReportsTheDataPlanesFailure(t *testing.T) {
	dataPlane, dataPlaneRequests := cutoverDataPlane("testdb", true)
	server := &answerLosingTernServer{TernServer: NewServer(dataPlane, nil), loseNext: 1}
	client := realServerGRPCClient(t, server)
	apply, _, controlRequests := newParkedCutoverApply(client)

	err := client.processPendingCutoverControlRequest(t.Context(), apply, wholeApplyTaskScope())
	require.ErrorContains(t, err, "outcome unknown")
	require.Len(t, dataPlaneRequests.requests, 1)
	assert.Equal(t, storage.ControlRequestPending, dataPlaneRequests.requests[0].Status)

	dataPlaneRequests.requests[0].Status = storage.ControlRequestFailed
	dataPlaneRequests.requests[0].ErrorMessage = "cutover failed: engine refused"

	require.Error(t, client.processPendingCutoverControlRequest(t.Context(), apply, wholeApplyTaskScope()))
	assert.Equal(t, storage.ControlRequestFailed, dataPlaneRequests.requests[0].Status, "the data plane's failed request stays failed")
	assert.Equal(t, storage.ControlRequestFailed, controlRequests.requests[0].Status)
	assert.Equal(t, "cutover failed: engine refused", controlRequests.requests[0].ErrorMessage)
}

// A data plane that has no such apply, or whose apply belongs to another
// database, refuses the cutover. That refusal fails the request at once with
// its reason rather than being held as a lost answer.
func TestGRPCClient_CutoverRefusedByTheDataPlanesLookupFailsAtOnce(t *testing.T) {
	tests := []struct {
		name           string
		database       string
		applyPresent   bool
		wantRequestErr string
	}{
		{name: "apply missing on the data plane", database: "testdb", wantRequestErr: "apply not found"},
		{name: "apply of another database", database: "otherdb", applyPresent: true, wantRequestErr: "outside this client's database scope"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dataPlane, _ := cutoverDataPlane(tt.database, tt.applyPresent)
			client := realServerGRPCClient(t, &answerLosingTernServer{TernServer: NewServer(dataPlane, nil)})
			apply, _, controlRequests := newParkedCutoverApply(client)

			err := client.processPendingCutoverControlRequest(t.Context(), apply, wholeApplyTaskScope())
			require.Error(t, err)
			assert.NotContains(t, err.Error(), "outcome unknown")
			assert.Equal(t, storage.ControlRequestFailed, controlRequests.requests[0].Status)
			assert.Contains(t, controlRequests.requests[0].ErrorMessage, tt.wantRequestErr)
		})
	}
}

// ageCutoverOutcomeUnknown stamps req's send for operationID as having lost
// its answer longer ago than the window.
func ageCutoverOutcomeUnknown(t *testing.T, req *storage.ApplyControlRequest, operationID int64) {
	t.Helper()
	metadata, err := req.WithCutoverOutcomeUnknownSince(operationID, time.Now().Add(-cutoverOutcomeUnknownWindow-time.Minute))
	require.NoError(t, err)
	req.Metadata = metadata
}

// applyLogMessages returns the messages of the timeline entries at level the
// client wrote.
func applyLogMessages(client *GRPCClient, level string) []string {
	var messages []string
	for _, entry := range client.storage.(*mockStorage).logs.logs {
		if entry.Level == level {
			messages = append(messages, entry.Message)
		}
	}
	return messages
}

// answerLosingTernServer is a data plane that handles each Cutover and then
// drops the answer of the first loseNext calls.
type answerLosingTernServer struct {
	ternv1.TernServer
	mu       sync.Mutex
	loseNext int
}

func (s *answerLosingTernServer) Cutover(ctx context.Context, req *ternv1.CutoverRequest) (*ternv1.CutoverResponse, error) {
	resp, err := s.TernServer.Cutover(ctx, req)
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.loseNext > 0 {
		s.loseNext--
		return nil, status.Error(codes.Unavailable, "answer lost")
	}
	return resp, err
}

// cutoverDataPlane is a data plane client for database, holding the parked
// apply newParkedCutoverApply sends to when applyPresent is set.
func cutoverDataPlane(database string, applyPresent bool) (*LocalClient, *testControlRequestStore) {
	requests := &testControlRequestStore{}
	var apply *storage.Apply
	if applyPresent {
		apply = &storage.Apply{ID: 7, ApplyIdentifier: "remote-cutover-not-accepted", Database: "testdb", Environment: "staging", State: state.Apply.WaitingForCutover}
	}
	return &LocalClient{
		config:  LocalConfig{Database: database, Type: storage.DatabaseTypeMySQL},
		storage: &mockStorage{applies: &mockApplyStore{apply: apply}, controlRequests: requests},
		logger:  slog.Default(),
	}, requests
}

// realServerGRPCClient is a GRPCClient connected over gRPC to srv.
func realServerGRPCClient(t *testing.T, srv ternv1.TernServer) *GRPCClient {
	t.Helper()
	lis, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "localhost:0")
	require.NoError(t, err)
	gs := grpc.NewServer()
	ternv1.RegisterTernServer(gs, srv)
	go func() { _ = gs.Serve(lis) }()
	t.Cleanup(gs.Stop)
	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { utils.CloseAndLog(conn) })
	return &GRPCClient{conn: conn, client: ternv1.NewTernClient(conn), storage: &mockStorage{}}
}
