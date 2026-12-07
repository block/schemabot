//go:build integration

package api

import (
	"context"
	"log/slog"
	"net/http"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/apitypes"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/storage/mysqlstore"
)

// An operator starts a stopped rollout and stops it again before any driver
// has claimed the start. The stop wins (CO-4): it withdraws the queued start in
// the same write that records it, so no claim resumes the rollout, and it is
// answered on the spot rather than left pending on a stopped apply where no
// drive would consume it (CO-2). Once a claim has already moved an operation to
// resuming, the stop stays pending for the drive that holds it, which answers
// it if it stands down without resuming anything. A stopped
// rollout with no start queued has nothing to stop, and the stop is refused
// with a code the CLI reports as already stopped (CO-6).
func TestStopWithdrawsAQueuedStart(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}

	ctx := t.Context()
	db := openMatrixStorage(t)
	stor := mysqlstore.New(db)
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	svc := New(stor, &ServerConfig{}, nil, logger)
	var withdrawnCallers []string
	svc.OnQueuedStartWithdrawn = func(apply *storage.Apply, caller string) {
		withdrawnCallers = append(withdrawnCallers, apply.ApplyIdentifier+" "+caller)
	}

	seedStoppedRollout := func(t *testing.T, identifier string, perOpState map[string]string) int64 {
		t.Helper()
		resetMatrixTables(t, ctx, db)
		withdrawnCallers = nil
		seed := seedGroupedApply(t, ctx, stor, multiOpSeed{
			applyIdentifier: identifier,
			parentState:     state.Apply.Stopped,
			cutoverPolicy:   storage.CutoverPolicyBarrier,
			onFailure:       storage.OnFailureHalt,
			deployments:     []string{"eu", "us", "au"},
			opState:         state.ApplyOperation.Stopped,
			taskState:       state.Task.Stopped,
			perOpState:      perOpState,
		})
		return seed.applyID
	}
	requestStart := func(t *testing.T, applyID int64) {
		t.Helper()
		_, _, err := stor.ControlRequests().RequestPending(ctx, &storage.ApplyControlRequest{
			ApplyID: applyID, Operation: storage.ControlOperationStart, Status: storage.ControlRequestPending, RequestedBy: "cli:alice",
		})
		require.NoError(t, err)
	}
	requireStatus := func(t *testing.T, applyID int64, operation storage.ControlOperation, want storage.ControlRequestStatus) {
		t.Helper()
		row, err := stor.ControlRequests().GetByOperation(ctx, applyID, operation)
		require.NoError(t, err)
		require.NotNil(t, row, "%s request row", operation)
		assert.Equal(t, want, row.Status, "%s request status", operation)
	}
	stop := func(t *testing.T, apply *storage.Apply) (*apitypes.StopResponse, int, error) {
		t.Helper()
		return svc.executeStopForApply(ctx, nil, apply, apply.ApplyIdentifier, "cli:bob", time.Time{})
	}

	t.Run("WithdrawsTheStartBeforeAnyClaim", func(t *testing.T) {
		applyID := seedStoppedRollout(t, "stop-withdraws-queued-start", nil)
		requestStart(t, applyID)

		resp, httpStatus, err := stop(t, getApply(t, ctx, stor, applyID))
		require.NoError(t, err)
		assert.Equal(t, http.StatusOK, httpStatus)
		assert.True(t, resp.Accepted)
		assert.Equal(t, apitypes.ControlStatusStartWithdrawn, resp.Status)

		requireStatus(t, applyID, storage.ControlOperationStart, storage.ControlRequestCompleted)
		requireStatus(t, applyID, storage.ControlOperationStop, storage.ControlRequestCompleted)
		assert.Equal(t, state.Apply.Stopped, getApply(t, ctx, stor, applyID).State, "the rollout stays stopped")
		assert.Equal(t, []string{"stop-withdraws-queued-start cli:bob"}, withdrawnCallers, "the PR is told once, with the stop's caller")
	})

	// The stop command's own path answers a finished apply before it reaches
	// any engine, and a stopped apply is not finished, so a stop issued as a
	// command still reaches the queued start and withdraws it.
	t.Run("TheStopCommandStillWithdrawsTheStartOfAStoppedApply", func(t *testing.T) {
		applyID := seedStoppedRollout(t, "stop-command-withdraws-queued-start", nil)
		requestStart(t, applyID)

		apply := getApply(t, ctx, stor, applyID)
		resp, _, err := svc.stopApply(ctx, nil, apply, apply.ApplyIdentifier, "cli:bob", time.Time{})
		require.NoError(t, err)
		assert.True(t, resp.Accepted)
		assert.Equal(t, apitypes.ControlStatusStartWithdrawn, resp.Status)

		requireStatus(t, applyID, storage.ControlOperationStart, storage.ControlRequestCompleted)
		assert.Equal(t, state.Apply.Stopped, getApply(t, ctx, stor, applyID).State, "the rollout stays stopped")
	})

	t.Run("LeavesTheStopToAClaimedOperation", func(t *testing.T) {
		applyID := seedStoppedRollout(t, "stop-after-start-claimed", map[string]string{"eu": state.ApplyOperation.Resuming})
		requestStart(t, applyID)

		resp, _, err := stop(t, getApply(t, ctx, stor, applyID))
		require.NoError(t, err)
		assert.True(t, resp.Accepted)
		assert.Empty(t, resp.Status, "the stop is pending like any stop of a running rollout")

		requireStatus(t, applyID, storage.ControlOperationStart, storage.ControlRequestCompleted)
		requireStatus(t, applyID, storage.ControlOperationStop, storage.ControlRequestPending)
		assert.Empty(t, withdrawnCallers, "the resumed drive updates the PR when the stop lands")
	})

	// A driver claims an operation for the queued start, and the stop withdraws
	// the start before that driver loads the parent. The drive finds nothing
	// left to deliver, stands its operation down, and answers the stop it was
	// left pending for, so the stop does not strand on the stopped rollout.
	t.Run("SettlesTheStopWhenTheClaimedDriveStandsDown", func(t *testing.T) {
		applyID := seedStoppedRollout(t, "stop-after-claim-stands-down", nil)
		requestStart(t, applyID)

		op, err := stor.ApplyOperations().FindNextApplyOperation(ctx, "driver-under-test")
		require.NoError(t, err)
		require.NotNil(t, op, "the queued start leases a stopped operation")
		require.Equal(t, applyID, op.ApplyID)

		resp, _, err := stop(t, getApply(t, ctx, stor, applyID))
		require.NoError(t, err)
		assert.True(t, resp.Accepted)
		assert.Empty(t, resp.Status, "the stop is left pending for the claimed drive")
		requireStatus(t, applyID, storage.ControlOperationStop, storage.ControlRequestPending)

		svc.recoverMultiApplyOperation(ctx, 1, op, op.Lease())

		requireStatus(t, applyID, storage.ControlOperationStart, storage.ControlRequestCompleted)
		requireStatus(t, applyID, storage.ControlOperationStop, storage.ControlRequestCompleted)
		assert.Equal(t, state.Apply.Stopped, getApply(t, ctx, stor, applyID).State, "the rollout stays stopped")
		ops, err := stor.ApplyOperations().ListByApply(ctx, applyID)
		require.NoError(t, err)
		for _, o := range ops {
			assert.Equal(t, state.ApplyOperation.Stopped, o.State, "operation %s rests stopped", o.Deployment)
		}
	})

	// A lone operation whose manifest still expects a sibling drives under the
	// operation lease, so its claim leaves the parent stopped. The stopped parent
	// is no proof the stop landed: the stop stays pending for the claimed drive,
	// with no immediate stop sent to the data plane to complete it early.
	t.Run("LeavesTheStopToTheDriveThatClaimedALoneOperation", func(t *testing.T) {
		resetMatrixTables(t, ctx, db)
		withdrawnCallers = nil
		seed := seedGroupedApply(t, ctx, stor, multiOpSeed{
			applyIdentifier: "stop-after-lone-operation-claimed",
			parentState:     state.Apply.Stopped,
			cutoverPolicy:   storage.CutoverPolicyBarrier,
			onFailure:       storage.OnFailureHalt,
			deployments:     []string{"eu"},
			opState:         state.ApplyOperation.Resuming,
			taskState:       state.Task.Stopped,
		})
		applyID := seed.applyID
		_, err := db.ExecContext(ctx, "UPDATE applies SET expected_operation_keys = ? WHERE id = ?", `["eu","us"]`, applyID)
		require.NoError(t, err)
		requestStart(t, applyID)
		client := &mockTernClient{stopResp: &ternv1.StopResponse{Accepted: true}}
		apply := getApply(t, ctx, stor, applyID)

		resp, _, err := svc.executeStopForApply(ctx, client, apply, apply.ApplyIdentifier, "cli:bob", time.Time{})
		require.NoError(t, err)
		assert.True(t, resp.Accepted)
		assert.Empty(t, resp.Status, "the stop is pending like any stop of a running rollout")

		assert.Nil(t, client.stopReq, "no immediate stop is sent for a drive that already claimed the operation")
		requireStatus(t, applyID, storage.ControlOperationStart, storage.ControlRequestCompleted)
		requireStatus(t, applyID, storage.ControlOperationStop, storage.ControlRequestPending)
		assert.Empty(t, withdrawnCallers, "the claimed drive updates the PR when the stop lands")
	})

	t.Run("StopsTheRolloutAClaimResumedSinceTheRead", func(t *testing.T) {
		resetMatrixTables(t, ctx, db)
		withdrawnCallers = nil
		seed := seedGroupedApply(t, ctx, stor, multiOpSeed{
			applyIdentifier: "stop-after-rollout-resumed",
			parentState:     state.Apply.Running,
			cutoverPolicy:   storage.CutoverPolicyBarrier,
			onFailure:       storage.OnFailureHalt,
			deployments:     []string{"eu", "us", "au"},
			opState:         state.ApplyOperation.Stopped,
			taskState:       state.Task.Stopped,
			perOpState:      map[string]string{"eu": state.ApplyOperation.Running},
		})
		applyID := seed.applyID
		requestStart(t, applyID)
		// The stop was read while the rollout was still stopped; a claim has
		// resumed it since.
		read := getApply(t, ctx, stor, applyID)
		read.State = state.Apply.Stopped

		resp, _, err := stop(t, read)
		require.NoError(t, err)
		assert.True(t, resp.Accepted)
		assert.Empty(t, resp.Status)
		requireStatus(t, applyID, storage.ControlOperationStop, storage.ControlRequestPending)
		assert.Empty(t, withdrawnCallers)
	})

	// requireStartRefused asserts a start sent at sentAt is refused because the
	// apply's latest stop was sent after it.
	requireStartRefused := func(t *testing.T, applyID int64, sentAt time.Time) {
		t.Helper()
		err := svc.rejectStartSentBeforeLatestStop(ctx, getApply(t, ctx, stor, applyID), "github:alice", sentAt)
		require.Error(t, err, "a start sent at %s", sentAt)
		assert.Equal(t, apitypes.ErrCodeStoppedAfterStart, ControlOperationErrorCode(err))
	}
	requireStartAdmitted := func(t *testing.T, applyID int64, sentAt time.Time) {
		t.Helper()
		require.NoError(t, svc.rejectStartSentBeforeLatestStop(ctx, getApply(t, ctx, stor, applyID), "github:alice", sentAt), "a start sent at %s", sentAt)
	}

	// A stopped rollout with no start queued and no stop request, such as one
	// stopped by its driver, refuses the stop as already stopped. The stop is
	// still the operator's latest word, so it is recorded completed with its
	// sent time, and a start sent before it is refused.
	t.Run("RefusesWithNoStartQueuedAndRecordsWhenItWasSent", func(t *testing.T) {
		applyID := seedStoppedRollout(t, "stop-already-stopped", nil)
		sentAt := time.Date(2026, 1, 15, 14, 30, 10, 0, time.UTC)

		apply := getApply(t, ctx, stor, applyID)
		_, _, err := svc.executeStopForApply(ctx, nil, apply, apply.ApplyIdentifier, "cli:bob", sentAt)
		require.Error(t, err)
		assert.Equal(t, http.StatusConflict, controlOperationHTTPStatus(err))
		assert.Equal(t, apitypes.ErrCodeAlreadyStopped, ControlOperationErrorCode(err))
		assert.ErrorContains(t, err, "schema change is already stopped")
		row, err := stor.ControlRequests().GetByOperation(ctx, applyID, storage.ControlOperationStop)
		require.NoError(t, err)
		require.NotNil(t, row, "the refused stop records when it was sent")
		assert.Equal(t, storage.ControlRequestCompleted, row.Status, "nothing is left for a driver to deliver")
		assert.Equal(t, "cli:bob", row.RequestedBy)
		assert.Empty(t, withdrawnCallers)

		requireStartRefused(t, applyID, sentAt.Add(-5*time.Second))
		requireStartAdmitted(t, applyID, sentAt.Add(time.Second))
	})

	// The operator sends start, stop, start, stop. The first stop withdraws the
	// first start; the second start is admitted and the second stop withdraws
	// it too. Redeliveries of either start then leave the rollout stopped, and
	// only a start sent after the second stop is admitted.
	t.Run("RefusesEveryStartSentBeforeTheLatestWithdrawingStop", func(t *testing.T) {
		applyID := seedStoppedRollout(t, "stop-withdraws-then-refuses", nil)
		t0 := time.Date(2026, 1, 15, 14, 30, 0, 0, time.UTC)
		firstStart, firstStop, secondStart, secondStop := t0, t0.Add(10*time.Second), t0.Add(20*time.Second), t0.Add(30*time.Second)

		requestStart(t, applyID)
		apply := getApply(t, ctx, stor, applyID)
		resp, _, err := svc.executeStopForApply(ctx, nil, apply, apply.ApplyIdentifier, "cli:bob", firstStop)
		require.NoError(t, err)
		assert.Equal(t, apitypes.ControlStatusStartWithdrawn, resp.Status)
		requireStartRefused(t, applyID, firstStart)

		requireStartAdmitted(t, applyID, secondStart)
		_, _, err = stor.ControlRequests().RequestPending(storage.WithStartSentAt(ctx, secondStart), &storage.ApplyControlRequest{
			ApplyID: applyID, Operation: storage.ControlOperationStart, Status: storage.ControlRequestPending, RequestedBy: "github:alice",
		})
		require.NoError(t, err, "the write that records the start admits it too")
		resp, _, err = svc.executeStopForApply(ctx, nil, getApply(t, ctx, stor, applyID), apply.ApplyIdentifier, "cli:bob", secondStop)
		require.NoError(t, err)
		assert.Equal(t, apitypes.ControlStatusStartWithdrawn, resp.Status)

		requireStartRefused(t, applyID, firstStart)
		requireStartRefused(t, applyID, secondStart)
		requireStartAdmitted(t, applyID, secondStop.Add(time.Second))
		assert.Equal(t, state.Apply.Stopped, getApply(t, ctx, stor, applyID).State)
	})

	// A stop on a rollout already stopped by an earlier stop is refused as
	// already stopped, but it is still the operator's latest stop: it moves
	// the sent time on the earlier stop's request forward, so a start sent
	// before it that arrives later leaves the rollout stopped. The request
	// keeps who stopped the rollout and its status. A freeze's sweep finds
	// nothing to stop here and records nothing.
	t.Run("RecordsWhenTheLatestStopWasSentOnAStoppedRollout", func(t *testing.T) {
		applyID := seedStoppedRollout(t, "stop-already-stopped-records-sent-at", nil)
		first := time.Date(2026, 1, 15, 14, 30, 0, 0, time.UTC)
		metadata, _, err := storage.WithStopSentAt([]byte(`{"stopped_count":3}`), first)
		require.NoError(t, err)
		_, _, err = stor.ControlRequests().RequestPending(ctx, &storage.ApplyControlRequest{
			ApplyID: applyID, Operation: storage.ControlOperationStop, Status: storage.ControlRequestPending,
			RequestedBy: "cli:alice", Metadata: metadata,
		})
		require.NoError(t, err)
		require.NoError(t, stor.ControlRequests().CompletePending(ctx, applyID, storage.ControlOperationStop))
		settled, err := stor.ControlRequests().GetByOperation(ctx, applyID, storage.ControlOperationStop)
		require.NoError(t, err)
		require.NotNil(t, settled)

		later := first.Add(5 * time.Second)
		apply := getApply(t, ctx, stor, applyID)
		_, _, err = svc.executeStopForApply(ctx, nil, apply, apply.ApplyIdentifier, "cli:bob", later)
		require.Error(t, err)
		assert.Equal(t, apitypes.ErrCodeAlreadyStopped, ControlOperationErrorCode(err))

		stop, err := stor.ControlRequests().GetByOperation(ctx, applyID, storage.ControlOperationStop)
		require.NoError(t, err)
		require.NotNil(t, stop)
		sentAt, found, err := stop.StopSentAt()
		require.NoError(t, err)
		require.True(t, found)
		assert.True(t, later.Equal(sentAt), "recorded %s, want %s", sentAt, later)
		assert.Equal(t, "cli:alice", stop.RequestedBy, "the stop that stopped the rollout is still named")
		assert.Equal(t, storage.ControlRequestCompleted, stop.Status)
		assert.Equal(t, settled.Revision, stop.Revision, "recording the sent time is not a new request")

		_, _, err = svc.stopApply(ctx, nil, apply, apply.ApplyIdentifier, storage.FreezeStopCaller("freeze-abc"), time.Time{})
		require.Error(t, err)
		assert.Equal(t, apitypes.ErrCodeAlreadyStopped, ControlOperationErrorCode(err))
		stop, err = stor.ControlRequests().GetByOperation(ctx, applyID, storage.ControlOperationStop)
		require.NoError(t, err)
		sentAt, _, err = stop.StopSentAt()
		require.NoError(t, err)
		assert.True(t, later.Equal(sentAt), "a freeze's sweep records nothing on a rollout already stopped")
	})

	// The operator stops the rollout, sends start, then stops it again. The
	// second stop finds the first still pending, and before it records its
	// sent time there, the first stop settles and the start, delivered late,
	// is queued against the first stop's earlier time. The second stop was
	// sent after the start, so it withdraws that start rather than answering
	// as already requested and leaving the start to resume the rollout.
	t.Run("WithdrawsAStartQueuedWhileJoiningAPendingStop", func(t *testing.T) {
		applyID := seedStoppedRollout(t, "stop-joins-pending-stop-that-settles", nil)
		firstStop := time.Date(2026, 1, 15, 14, 30, 0, 0, time.UTC)
		start, secondStop := firstStop.Add(10*time.Second), firstStop.Add(20*time.Second)
		metadata, _, err := storage.WithStopSentAt([]byte(`{"stopped_count":3}`), firstStop)
		require.NoError(t, err)
		_, _, err = stor.ControlRequests().RequestPending(ctx, &storage.ApplyControlRequest{
			ApplyID: applyID, Operation: storage.ControlOperationStop, Status: storage.ControlRequestPending,
			RequestedBy: "cli:alice", Metadata: metadata,
		})
		require.NoError(t, err)

		controls := &settleBeforeRecordingStore{ControlRequestStore: stor.ControlRequests(), beforeRecording: func() {
			require.NoError(t, stor.ControlRequests().CompletePending(ctx, applyID, storage.ControlOperationStop))
			_, _, err := stor.ControlRequests().RequestPending(storage.WithStartSentAt(ctx, start), &storage.ApplyControlRequest{
				ApplyID: applyID, Operation: storage.ControlOperationStart, Status: storage.ControlRequestPending, RequestedBy: "github:carol",
			})
			require.NoError(t, err, "the start is admitted against the first stop's time")
		}}
		racing := New(&controlStoreOverride{Storage: stor, controls: controls}, &ServerConfig{}, nil, logger)
		racing.OnQueuedStartWithdrawn = svc.OnQueuedStartWithdrawn

		apply := getApply(t, ctx, stor, applyID)
		resp, _, err := racing.executeStopForApply(ctx, nil, apply, apply.ApplyIdentifier, "cli:bob", secondStop)
		require.NoError(t, err)
		assert.Equal(t, apitypes.ControlStatusStartWithdrawn, resp.Status)
		requireStatus(t, applyID, storage.ControlOperationStart, storage.ControlRequestCompleted)
		assert.Equal(t, state.Apply.Stopped, getApply(t, ctx, stor, applyID).State, "the rollout stays stopped")
		assert.Equal(t, []string{"stop-joins-pending-stop-that-settles cli:bob"}, withdrawnCallers)
		requireStartRefused(t, applyID, start)
	})

	// setState moves the apply and every operation to state, as a drive that
	// stops or resumes the rollout does.
	setState := func(t *testing.T, applyID int64, applyState, opState string) {
		t.Helper()
		_, err := db.ExecContext(ctx, "UPDATE applies SET state = ? WHERE id = ?", applyState, applyID)
		require.NoError(t, err)
		_, err = db.ExecContext(ctx, "UPDATE apply_operations SET state = ? WHERE apply_id = ?", opState, applyID)
		require.NoError(t, err)
	}

	// The operator's stop reads a running rollout with no stop pending. Before
	// it records its own request, another operator's stop is recorded, so it
	// finds that stop pending. Before it records its sent time there, that
	// stop lands and a start sent between the two stops is queued against the
	// first stop's earlier time. The second stop was sent after the start, so
	// it withdraws that start rather than answering as already requested.
	t.Run("WithdrawsAStartQueuedWhileJoiningAStopRecordedAfterTheRead", func(t *testing.T) {
		resetMatrixTables(t, ctx, db)
		withdrawnCallers = nil
		seed := seedGroupedApply(t, ctx, stor, multiOpSeed{
			applyIdentifier: "stop-joins-stop-recorded-after-read",
			parentState:     state.Apply.Running,
			cutoverPolicy:   storage.CutoverPolicyBarrier,
			onFailure:       storage.OnFailureHalt,
			deployments:     []string{"eu", "us", "au"},
			opState:         state.ApplyOperation.Running,
			taskState:       state.Task.Running,
		})
		applyID := seed.applyID
		firstStop := time.Date(2026, 1, 15, 14, 30, 0, 0, time.UTC)
		start, secondStop := firstStop.Add(10*time.Second), firstStop.Add(20*time.Second)

		controls := &settleBeforeRecordingStore{ControlRequestStore: stor.ControlRequests()}
		controls.beforeRequesting = func() {
			metadata, _, err := storage.WithStopSentAt([]byte(`{"stopped_count":3}`), firstStop)
			require.NoError(t, err)
			_, _, err = stor.ControlRequests().RequestPending(ctx, &storage.ApplyControlRequest{
				ApplyID: applyID, Operation: storage.ControlOperationStop, Status: storage.ControlRequestPending,
				RequestedBy: "cli:alice", Metadata: metadata,
			})
			require.NoError(t, err)
		}
		controls.beforeRecording = func() {
			require.NoError(t, stor.ControlRequests().CompletePending(ctx, applyID, storage.ControlOperationStop))
			setState(t, applyID, state.Apply.Stopped, state.ApplyOperation.Stopped)
			_, _, err := stor.ControlRequests().RequestPending(storage.WithStartSentAt(ctx, start), &storage.ApplyControlRequest{
				ApplyID: applyID, Operation: storage.ControlOperationStart, Status: storage.ControlRequestPending, RequestedBy: "github:carol",
			})
			require.NoError(t, err, "the start is admitted against the first stop's time")
		}
		racing := New(&controlStoreOverride{Storage: stor, controls: controls}, &ServerConfig{}, nil, logger)
		racing.OnQueuedStartWithdrawn = svc.OnQueuedStartWithdrawn

		apply := getApply(t, ctx, stor, applyID)
		resp, _, err := racing.executeStopForApply(ctx, nil, apply, apply.ApplyIdentifier, "cli:bob", secondStop)
		require.NoError(t, err)
		require.Nil(t, controls.beforeRequesting, "the stop found the other stop pending when it wrote its request")
		require.Nil(t, controls.beforeRecording, "the stop recorded its sent time on the other stop")
		assert.Equal(t, apitypes.ControlStatusStartWithdrawn, resp.Status)
		requireStatus(t, applyID, storage.ControlOperationStart, storage.ControlRequestCompleted)
		assert.Equal(t, state.Apply.Stopped, getApply(t, ctx, stor, applyID).State, "the rollout stays stopped")
		assert.Equal(t, []string{"stop-joins-stop-recorded-after-read cli:bob"}, withdrawnCallers)
		requireStartRefused(t, applyID, start)
	})

	// The operator stops the rollout, sends start, then stops it again. The
	// second stop finds the first still pending, and before it records its
	// sent time there, the first stop lands, the start is queued, and a
	// driver claims it and resumes the rollout. The second stop was sent after
	// the start, so it is recorded as a new pending stop for the resumed
	// rollout's drive rather than answered as already requested.
	t.Run("StopsTheRolloutAStartResumedWhileJoiningAPendingStop", func(t *testing.T) {
		applyID := seedStoppedRollout(t, "stop-joins-pending-stop-start-resumes", nil)
		firstStop := time.Date(2026, 1, 15, 14, 30, 0, 0, time.UTC)
		start, secondStop := firstStop.Add(10*time.Second), firstStop.Add(20*time.Second)
		metadata, _, err := storage.WithStopSentAt([]byte(`{"stopped_count":3}`), firstStop)
		require.NoError(t, err)
		_, _, err = stor.ControlRequests().RequestPending(ctx, &storage.ApplyControlRequest{
			ApplyID: applyID, Operation: storage.ControlOperationStop, Status: storage.ControlRequestPending,
			RequestedBy: "cli:alice", Metadata: metadata,
		})
		require.NoError(t, err)

		controls := &settleBeforeRecordingStore{ControlRequestStore: stor.ControlRequests(), beforeRecording: func() {
			require.NoError(t, stor.ControlRequests().CompletePending(ctx, applyID, storage.ControlOperationStop))
			_, _, err := stor.ControlRequests().RequestPending(storage.WithStartSentAt(ctx, start), &storage.ApplyControlRequest{
				ApplyID: applyID, Operation: storage.ControlOperationStart, Status: storage.ControlRequestPending, RequestedBy: "github:carol",
			})
			require.NoError(t, err, "the start is admitted against the first stop's time")
			require.NoError(t, stor.ControlRequests().CompletePending(ctx, applyID, storage.ControlOperationStart))
			setState(t, applyID, state.Apply.Running, state.ApplyOperation.Running)
		}}
		racing := New(&controlStoreOverride{Storage: stor, controls: controls}, &ServerConfig{}, nil, logger)
		racing.OnQueuedStartWithdrawn = svc.OnQueuedStartWithdrawn

		apply := getApply(t, ctx, stor, applyID)
		resp, httpStatus, err := racing.executeStopForApply(ctx, nil, apply, apply.ApplyIdentifier, "cli:bob", secondStop)
		require.NoError(t, err)
		require.Nil(t, controls.beforeRecording, "the stop recorded its sent time on the other stop")
		assert.Equal(t, http.StatusOK, httpStatus)
		assert.True(t, resp.Accepted)
		assert.Empty(t, resp.Status, "the stop is pending like any stop of a running rollout")
		stopRow, err := stor.ControlRequests().GetByOperation(ctx, applyID, storage.ControlOperationStop)
		require.NoError(t, err)
		require.NotNil(t, stopRow)
		assert.Equal(t, storage.ControlRequestPending, stopRow.Status, "the resumed rollout's drive delivers the stop")
		assert.Equal(t, "cli:bob", stopRow.RequestedBy)
		sentAt, found, err := stopRow.StopSentAt()
		require.NoError(t, err)
		require.True(t, found)
		assert.True(t, secondStop.Equal(sentAt), "recorded %s, want %s", sentAt, secondStop)
		assert.Equal(t, state.Apply.Running, getApply(t, ctx, stor, applyID).State)
		assert.Empty(t, withdrawnCallers, "there is no queued start left to withdraw")
	})
}

// settleBeforeRecordingStore runs beforeRequesting once, just before the first
// write of a new stop request, as another pod recording its own stop at that
// moment would. It runs beforeRecording once, just before the first write that
// records a stop's sent time on the stop request, as another pod's drive
// settling that stop at that moment would.
type settleBeforeRecordingStore struct {
	storage.ControlRequestStore
	beforeRequesting func()
	beforeRecording  func()
}

func (s *settleBeforeRecordingStore) RequestPending(ctx context.Context, req *storage.ApplyControlRequest) (*storage.ApplyControlRequest, bool, error) {
	if req.Operation == storage.ControlOperationStop && s.beforeRequesting != nil {
		run := s.beforeRequesting
		s.beforeRequesting = nil
		run()
	}
	return s.ControlRequestStore.RequestPending(ctx, req)
}

func (s *settleBeforeRecordingStore) UpdateMetadata(ctx context.Context, applyID int64, operation storage.ControlOperation, update func(*storage.ApplyControlRequest) ([]byte, error)) (bool, error) {
	if operation == storage.ControlOperationStop && s.beforeRecording != nil {
		run := s.beforeRecording
		s.beforeRecording = nil
		run()
	}
	return s.ControlRequestStore.UpdateMetadata(ctx, applyID, operation, update)
}

// controlStoreOverride is storage whose control request store is controls.
type controlStoreOverride struct {
	storage.Storage
	controls storage.ControlRequestStore
}

func (s *controlStoreOverride) ControlRequests() storage.ControlRequestStore { return s.controls }
