package storagetest

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

// TestControlRequests runs the behavioral parity suite for
// storage.ControlRequestStore: the durable pending-request lifecycle
// (request/complete/fail), convergence of concurrent requests on one row, the
// release latch, the settled-request audit read, remote-failure mirroring, and
// the apply-lease guard on pending resolution.
func TestControlRequests(t *testing.T, h Harness) {
	// createControlRequestApply creates a stopped apply — the state an
	// operator's start request targets — and returns its ID.
	createControlRequestApply := func(t *testing.T, store storage.Storage, dbName, applyIdentifier string) int64 {
		t.Helper()
		lock := CreateLock(t, store, dbName, storage.DatabaseTypeMySQL)
		apply := CreateApplyWithStateAndEnv(t, store, lock, applyIdentifier, 801, state.Apply.Stopped, "staging")
		return apply.ID
	}

	// RequestPending_ReturnsExistingPending verifies a repeat request while
	// one is already pending returns the existing durable row — with its
	// original metadata — and reports alreadyPending, so a retried command
	// cannot queue duplicate work or change the payload in flight.
	t.Run("RequestPending_ReturnsExistingPending", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)

		applyID := createControlRequestApply(t, store, "control_pending_db", "apply_control_pending")
		first, alreadyPending, err := store.ControlRequests().RequestPending(ctx, &storage.ApplyControlRequest{
			ApplyID:     applyID,
			Operation:   storage.ControlOperationStart,
			Status:      storage.ControlRequestPending,
			RequestedBy: "operator",
			Metadata:    []byte(`{"started_count":1}`),
		})
		require.NoError(t, err)
		require.False(t, alreadyPending)

		second, alreadyPending, err := store.ControlRequests().RequestPending(ctx, &storage.ApplyControlRequest{
			ApplyID:     applyID,
			Operation:   storage.ControlOperationStart,
			Status:      storage.ControlRequestPending,
			RequestedBy: "operator",
			Metadata:    []byte(`{"started_count":2}`),
		})
		require.NoError(t, err)
		require.True(t, alreadyPending)

		assert.Equal(t, first.ID, second.ID)
		assert.JSONEq(t, string(first.Metadata), string(second.Metadata))
	})

	// RequestPendingSuperseding_CompletesTheSupersededRequest verifies that a
	// stop recorded over a pending start completes that start in the same write,
	// so the stop is the only request left pending on the apply.
	t.Run("RequestPendingSuperseding_CompletesTheSupersededRequest", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)

		applyID := createControlRequestApply(t, store, "control_supersede_db", "apply_control_supersede")
		_, _, err := store.ControlRequests().RequestPending(ctx, &storage.ApplyControlRequest{
			ApplyID: applyID, Operation: storage.ControlOperationStart, Status: storage.ControlRequestPending, RequestedBy: "first-operator",
		})
		require.NoError(t, err)

		stop, alreadyPending, err := store.ControlRequests().RequestPendingSuperseding(ctx, &storage.ApplyControlRequest{
			ApplyID: applyID, Operation: storage.ControlOperationStop, Status: storage.ControlRequestPending, RequestedBy: "second-operator",
			Metadata: []byte(`{"stopped_count":2}`),
		}, storage.ControlOperationStart)
		require.NoError(t, err)
		assert.False(t, alreadyPending)
		assert.Equal(t, storage.ControlOperationStop, stop.Operation)
		assert.Equal(t, "second-operator", stop.RequestedBy)

		pendingStart, err := store.ControlRequests().GetPending(ctx, applyID, storage.ControlOperationStart)
		require.NoError(t, err)
		assert.Nil(t, pendingStart, "the superseded start is no longer pending")
		start, err := store.ControlRequests().GetByOperation(ctx, applyID, storage.ControlOperationStart)
		require.NoError(t, err)
		require.NotNil(t, start)
		assert.Equal(t, storage.ControlRequestCompleted, start.Status)
		assert.NotNil(t, start.CompletedAt)
	})

	// RequestPendingSuperseding_FailedRequestKeepsTheSupersededPending verifies
	// that the two writes land together: a stop whose own write fails leaves the
	// start it would have superseded pending, so no acknowledged command is lost.
	t.Run("RequestPendingSuperseding_FailedRequestKeepsTheSupersededPending", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)

		applyID := createControlRequestApply(t, store, "control_supersede_fail_db", "apply_control_supersede_fail")
		_, _, err := store.ControlRequests().RequestPending(ctx, &storage.ApplyControlRequest{
			ApplyID: applyID, Operation: storage.ControlOperationStart, Status: storage.ControlRequestPending, RequestedBy: "first-operator",
		})
		require.NoError(t, err)

		_, _, err = store.ControlRequests().RequestPendingSuperseding(ctx, &storage.ApplyControlRequest{
			ApplyID: applyID, Operation: storage.ControlOperationStop, Status: storage.ControlRequestPending, RequestedBy: "second-operator",
			Metadata: []byte(`{not json`),
		}, storage.ControlOperationStart)
		require.Error(t, err, "the metadata column rejects invalid JSON, failing the stop's own write")

		start, err := store.ControlRequests().GetPending(ctx, applyID, storage.ControlOperationStart)
		require.NoError(t, err)
		require.NotNil(t, start, "the start stays pending when the stop that supersedes it is not recorded")
		assert.Equal(t, "first-operator", start.RequestedBy)
		stop, err := store.ControlRequests().GetByOperation(ctx, applyID, storage.ControlOperationStop)
		require.NoError(t, err)
		assert.Nil(t, stop)
	})

	requestStart := func(t *testing.T, store storage.Storage, applyID int64) {
		t.Helper()
		_, _, err := store.ControlRequests().RequestPending(t.Context(), &storage.ApplyControlRequest{
			ApplyID: applyID, Operation: storage.ControlOperationStart, Status: storage.ControlRequestPending, RequestedBy: "start-operator",
		})
		require.NoError(t, err)
	}
	stopRequest := func(applyID int64) *storage.ApplyControlRequest {
		return &storage.ApplyControlRequest{
			ApplyID: applyID, Operation: storage.ControlOperationStop, Status: storage.ControlRequestPending, RequestedBy: "stop-operator",
			Metadata: []byte(`{"stopped_count":2}`),
		}
	}
	requireRequestStatus := func(t *testing.T, store storage.Storage, applyID int64, operation storage.ControlOperation, want storage.ControlRequestStatus) *storage.ApplyControlRequest {
		t.Helper()
		row, err := store.ControlRequests().GetByOperation(t.Context(), applyID, operation)
		require.NoError(t, err)
		require.NotNil(t, row, "%s request row", operation)
		assert.Equal(t, want, row.Status, "%s request status", operation)
		return row
	}
	// insertOperations attaches one operation per state to the apply.
	insertOperations := func(t *testing.T, store storage.Storage, applyID int64, opStates ...string) {
		t.Helper()
		for i, opState := range opStates {
			id, err := store.ApplyOperations().Insert(t.Context(), &storage.ApplyOperation{ApplyID: applyID, Deployment: fmt.Sprintf("region-%d", i), OperationKey: "schema"})
			require.NoError(t, err)
			require.NoError(t, store.ApplyOperations().UpdateState(t.Context(), id, opState))
		}
	}

	// StopQueuedStart_WithdrawsTheStart verifies that a stop arriving while a
	// stopped rollout's start waits for its first claim withdraws that start and
	// is itself answered on the spot: both requests are completed, so no claim
	// resumes the rollout and no stop is left pending on a stopped apply, where
	// no drive would ever consume it.
	t.Run("StopQueuedStart_WithdrawsTheStart", func(t *testing.T) {
		store := h.NewStorage(t)
		applyID := createControlRequestApply(t, store, "control_withdraw_db", "apply_control_withdraw")
		insertOperations(t, store, applyID, state.ApplyOperation.Stopped, state.ApplyOperation.Stopped)
		requestStart(t, store, applyID)

		stop, outcome, err := store.ControlRequests().StopQueuedStart(t.Context(), stopRequest(applyID), true)
		require.NoError(t, err)
		assert.Equal(t, storage.QueuedStartWithdrawn, outcome)
		require.NotNil(t, stop)
		assert.Equal(t, storage.ControlRequestCompleted, stop.Status)
		assert.Equal(t, "stop-operator", stop.RequestedBy)
		assert.JSONEq(t, `{"stopped_count":2}`, string(stop.Metadata))
		assert.NotNil(t, stop.CompletedAt)

		requireRequestStatus(t, store, applyID, storage.ControlOperationStart, storage.ControlRequestCompleted)
		requireRequestStatus(t, store, applyID, storage.ControlOperationStop, storage.ControlRequestCompleted)
	})

	// StopQueuedStart_LeavesTheStopToAClaimedOperation verifies that once a
	// claim has moved one of a rollout's operations to resuming, the stop is
	// recorded pending for the drive that holds it, so that drive stands down,
	// while the start it would otherwise resume the rest of the rollout under
	// is still withdrawn.
	t.Run("StopQueuedStart_LeavesTheStopToAClaimedOperation", func(t *testing.T) {
		store := h.NewStorage(t)
		applyID := createControlRequestApply(t, store, "control_withdraw_claimed_db", "apply_control_withdraw_claimed")
		insertOperations(t, store, applyID, state.ApplyOperation.Resuming, state.ApplyOperation.Stopped)
		requestStart(t, store, applyID)

		stop, outcome, err := store.ControlRequests().StopQueuedStart(t.Context(), stopRequest(applyID), true)
		require.NoError(t, err)
		assert.Equal(t, storage.QueuedStartStopPending, outcome)
		require.NotNil(t, stop)
		assert.Equal(t, storage.ControlRequestPending, stop.Status)
		assert.Nil(t, stop.CompletedAt)

		requireRequestStatus(t, store, applyID, storage.ControlOperationStart, storage.ControlRequestCompleted)
		requireRequestStatus(t, store, applyID, storage.ControlOperationStop, storage.ControlRequestPending)
	})

	// StopQueuedStart_ParentLeaseClaimNeedsNoStop verifies that an apply driven
	// under its own lease gets a completed stop even when an operation was
	// claimed: that drive must claim the apply itself before it resumes
	// anything, and the claim refuses once the start is no longer pending.
	t.Run("StopQueuedStart_ParentLeaseClaimNeedsNoStop", func(t *testing.T) {
		store := h.NewStorage(t)
		applyID := createControlRequestApply(t, store, "control_withdraw_parent_db", "apply_control_withdraw_parent")
		insertOperations(t, store, applyID, state.ApplyOperation.Resuming)
		requestStart(t, store, applyID)

		_, outcome, err := store.ControlRequests().StopQueuedStart(t.Context(), stopRequest(applyID), false)
		require.NoError(t, err)
		assert.Equal(t, storage.QueuedStartWithdrawn, outcome)
		requireRequestStatus(t, store, applyID, storage.ControlOperationStart, storage.ControlRequestCompleted)
		requireRequestStatus(t, store, applyID, storage.ControlOperationStop, storage.ControlRequestCompleted)
	})

	// StopQueuedStart_RearmsASettledStop verifies the stop row an earlier stop
	// left completed is re-armed with the new caller and a new revision,
	// keeping one row per apply and operation.
	t.Run("StopQueuedStart_RearmsASettledStop", func(t *testing.T) {
		store := h.NewStorage(t)
		applyID := createControlRequestApply(t, store, "control_withdraw_rearm_db", "apply_control_withdraw_rearm")
		earlier, _, err := store.ControlRequests().RequestPending(t.Context(), &storage.ApplyControlRequest{
			ApplyID: applyID, Operation: storage.ControlOperationStop, Status: storage.ControlRequestPending, RequestedBy: "earlier-operator",
		})
		require.NoError(t, err)
		require.NoError(t, store.ControlRequests().CompletePending(t.Context(), applyID, storage.ControlOperationStop))
		requestStart(t, store, applyID)

		stop, outcome, err := store.ControlRequests().StopQueuedStart(t.Context(), stopRequest(applyID), true)
		require.NoError(t, err)
		assert.Equal(t, storage.QueuedStartWithdrawn, outcome)
		require.NotNil(t, stop)
		assert.Equal(t, earlier.ID, stop.ID)
		assert.Equal(t, "stop-operator", stop.RequestedBy)
		assert.Equal(t, storage.ControlRequestCompleted, stop.Status)
		assert.Equal(t, earlier.Revision+1, stop.Revision, "re-arming advances the revision")
	})

	// StopQueuedStart_WritesNothingOnceAClaimResumedTheApply verifies that a
	// claim which already moved the apply out of stopped wins: nothing is
	// written, so the start that claim acted on stays pending for its drive,
	// and the stop is left to the path for a running apply.
	t.Run("StopQueuedStart_WritesNothingOnceAClaimResumedTheApply", func(t *testing.T) {
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "control_withdraw_resumed_db", storage.DatabaseTypeMySQL)
		apply := CreateApplyWithStateAndEnv(t, store, lock, "apply_control_withdraw_resumed", 801, state.Apply.Resuming, "staging")
		requestStart(t, store, apply.ID)

		stop, outcome, err := store.ControlRequests().StopQueuedStart(t.Context(), stopRequest(apply.ID), true)
		require.NoError(t, err)
		assert.Equal(t, storage.QueuedStartApplyNotStopped, outcome)
		assert.Nil(t, stop)
		requireRequestStatus(t, store, apply.ID, storage.ControlOperationStart, storage.ControlRequestPending)
		row, err := store.ControlRequests().GetByOperation(t.Context(), apply.ID, storage.ControlOperationStop)
		require.NoError(t, err)
		assert.Nil(t, row)
	})

	// stopSentAt returns a stop request for applyID sent at sentAt, by caller.
	stopSentAt := func(t *testing.T, applyID int64, caller string, sentAt time.Time) *storage.ApplyControlRequest {
		t.Helper()
		metadata, _, err := storage.WithStopSentAt([]byte(`{"stopped_count":2}`), sentAt)
		require.NoError(t, err)
		return &storage.ApplyControlRequest{
			ApplyID: applyID, Operation: storage.ControlOperationStop, Status: storage.ControlRequestPending, RequestedBy: caller,
			Metadata: metadata,
		}
	}
	requireStopSentAt := func(t *testing.T, store storage.Storage, applyID int64, want time.Time) *storage.ApplyControlRequest {
		t.Helper()
		row, err := store.ControlRequests().GetByOperation(t.Context(), applyID, storage.ControlOperationStop)
		require.NoError(t, err)
		require.NotNil(t, row, "stop request row")
		got, found, err := row.StopSentAt()
		require.NoError(t, err)
		require.True(t, found, "the stop request records when it was sent")
		assert.WithinDuration(t, want, got, time.Second, "the stop records when it was sent")
		return row
	}
	startSentAt := func(t *testing.T, store storage.Storage, applyID int64, sentAt time.Time) error {
		t.Helper()
		_, _, err := store.ControlRequests().RequestPending(storage.WithStartSentAt(t.Context(), sentAt), &storage.ApplyControlRequest{
			ApplyID: applyID, Operation: storage.ControlOperationStart, Status: storage.ControlRequestPending, RequestedBy: "start-operator",
		})
		return err
	}
	t1 := time.Date(2026, time.December, 1, 14, 30, 0, 0, time.UTC)
	t2, t3, t4 := t1.Add(10*time.Second), t1.Add(20*time.Second), t1.Add(30*time.Second)

	// StopQueuedStart_RecordsTheSentTimeWithoutAQueuedStart verifies a stop on
	// a stopped apply with no start waiting, and no stop request yet, records
	// itself completed with its sent time, so the write that records a start
	// sent before it refuses that start, and one sent after it is recorded.
	t.Run("StopQueuedStart_RecordsTheSentTimeWithoutAQueuedStart", func(t *testing.T) {
		store := h.NewStorage(t)
		applyID := createControlRequestApply(t, store, "control_stop_none_sent_db", "apply_control_stop_none_sent")

		_, outcome, err := store.ControlRequests().StopQueuedStart(t.Context(), stopSentAt(t, applyID, "stop-operator", t2), true)
		require.NoError(t, err)
		assert.Equal(t, storage.QueuedStartNone, outcome)
		row := requireStopSentAt(t, store, applyID, t2)
		assert.Equal(t, storage.ControlRequestCompleted, row.Status)
		assert.Equal(t, "stop-operator", row.RequestedBy)

		require.ErrorIs(t, startSentAt(t, store, applyID, t1), storage.ErrStartSentBeforeLatestStop)
		require.ErrorIs(t, startSentAt(t, store, applyID, t2), storage.ErrStartSentBeforeLatestStop, "a tie goes to the stop")
		start, err := store.ControlRequests().GetByOperation(t.Context(), applyID, storage.ControlOperationStart)
		require.NoError(t, err)
		assert.Nil(t, start, "a refused start records nothing")
		require.NoError(t, startSentAt(t, store, applyID, t3))
		requireRequestStatus(t, store, applyID, storage.ControlOperationStart, storage.ControlRequestPending)
	})

	// StopQueuedStart_KeepsTheStopInEffect verifies a stop that finds a stop
	// request already in effect takes only the later sent time: it keeps who
	// sent the stop in effect and its status, and a stop delivered late does
	// not move the time back.
	t.Run("StopQueuedStart_KeepsTheStopInEffect", func(t *testing.T) {
		store := h.NewStorage(t)
		applyID := createControlRequestApply(t, store, "control_stop_in_effect_db", "apply_control_stop_in_effect")
		_, outcome, err := store.ControlRequests().StopQueuedStart(t.Context(), stopSentAt(t, applyID, "earlier-operator", t3), true)
		require.NoError(t, err)
		require.Equal(t, storage.QueuedStartNone, outcome)

		_, _, err = store.ControlRequests().StopQueuedStart(t.Context(), stopSentAt(t, applyID, "late-operator", t2), true)
		require.NoError(t, err)
		row := requireStopSentAt(t, store, applyID, t3)
		assert.Equal(t, "earlier-operator", row.RequestedBy, "the stop in effect keeps who sent it")

		_, _, err = store.ControlRequests().StopQueuedStart(t.Context(), stopSentAt(t, applyID, "later-operator", t4), true)
		require.NoError(t, err)
		row = requireStopSentAt(t, store, applyID, t4)
		assert.Equal(t, "earlier-operator", row.RequestedBy)
		assert.Equal(t, storage.ControlRequestCompleted, row.Status)
	})

	// StopQueuedStart_RecordsOverAFailedStop verifies a stop request that
	// failed, and so did not stop the apply, is re-armed completed by a stop
	// that finds the apply stopped, so a start sent before that stop is refused.
	t.Run("StopQueuedStart_RecordsOverAFailedStop", func(t *testing.T) {
		store := h.NewStorage(t)
		applyID := createControlRequestApply(t, store, "control_stop_over_failed_db", "apply_control_stop_over_failed")
		_, _, err := store.ControlRequests().RequestPending(t.Context(), stopRequest(applyID))
		require.NoError(t, err)
		require.NoError(t, store.ControlRequests().FailPending(t.Context(), applyID, storage.ControlOperationStop, "engine refused the stop"))

		_, outcome, err := store.ControlRequests().StopQueuedStart(t.Context(), stopSentAt(t, applyID, "stop-operator", t2), true)
		require.NoError(t, err)
		assert.Equal(t, storage.QueuedStartNone, outcome)
		row := requireStopSentAt(t, store, applyID, t2)
		assert.Equal(t, storage.ControlRequestCompleted, row.Status)
		require.ErrorIs(t, startSentAt(t, store, applyID, t1), storage.ErrStartSentBeforeLatestStop)
	})

	// RequestPending_RearmingAStopKeepsTheLaterSentTime verifies a stop that
	// re-arms a settled stop request, or withdraws a queued start, never moves
	// the recorded sent time back: a stop sent earlier but delivered later
	// keeps the later stop's time, so a start sent between the two stays
	// refused.
	t.Run("RequestPending_RearmingAStopKeepsTheLaterSentTime", func(t *testing.T) {
		store := h.NewStorage(t)
		applyID := createControlRequestApply(t, store, "control_stop_rearm_sent_db", "apply_control_stop_rearm_sent")
		_, _, err := store.ControlRequests().RequestPending(t.Context(), stopSentAt(t, applyID, "later-operator", t3))
		require.NoError(t, err)
		require.NoError(t, store.ControlRequests().CompletePending(t.Context(), applyID, storage.ControlOperationStop))

		_, _, err = store.ControlRequests().RequestPending(t.Context(), stopSentAt(t, applyID, "late-operator", t1))
		require.NoError(t, err)
		requireStopSentAt(t, store, applyID, t3)
		require.NoError(t, store.ControlRequests().CompletePending(t.Context(), applyID, storage.ControlOperationStop))
		require.ErrorIs(t, startSentAt(t, store, applyID, t2), storage.ErrStartSentBeforeLatestStop)

		requestStart(t, store, applyID)
		_, outcome, err := store.ControlRequests().StopQueuedStart(t.Context(), stopSentAt(t, applyID, "late-operator", t1), true)
		require.NoError(t, err)
		require.Equal(t, storage.QueuedStartWithdrawn, outcome)
		requireStopSentAt(t, store, applyID, t3)
	})

	// RequestPending_RearmingAFailedStopDropsItsSentTime verifies a stop that
	// re-arms a stop request that failed records only its own sent time. The
	// failed stop never took effect, so a start sent between the two stops is
	// ordered against the stop that did, and is admitted.
	t.Run("RequestPending_RearmingAFailedStopDropsItsSentTime", func(t *testing.T) {
		store := h.NewStorage(t)
		applyID := createControlRequestApply(t, store, "control_stop_rearm_failed_db", "apply_control_stop_rearm_failed")
		_, _, err := store.ControlRequests().RequestPending(t.Context(), stopSentAt(t, applyID, "failed-operator", t3))
		require.NoError(t, err)
		require.NoError(t, store.ControlRequests().FailPending(t.Context(), applyID, storage.ControlOperationStop, "engine refused the stop"))

		_, _, err = store.ControlRequests().RequestPending(t.Context(), stopSentAt(t, applyID, "late-operator", t1))
		require.NoError(t, err)
		requireStopSentAt(t, store, applyID, t1)
		require.NoError(t, store.ControlRequests().CompletePending(t.Context(), applyID, storage.ControlOperationStop))
		require.NoError(t, startSentAt(t, store, applyID, t2), "a start sent after the stop that took effect is admitted")
	})

	// StopQueuedStart_RecordingOverAFailedStopDropsItsSentTime verifies a stop
	// that finds the apply stopped, with no start queued, and records itself
	// over a stop request that failed keeps only its own sent time. The failed
	// stop never took effect, so a start sent between the two stops is ordered
	// against the stop that did, and is admitted.
	t.Run("StopQueuedStart_RecordingOverAFailedStopDropsItsSentTime", func(t *testing.T) {
		store := h.NewStorage(t)
		applyID := createControlRequestApply(t, store, "control_stop_in_effect_failed_db", "apply_control_stop_in_effect_failed")
		_, _, err := store.ControlRequests().RequestPending(t.Context(), stopSentAt(t, applyID, "failed-operator", t3))
		require.NoError(t, err)
		require.NoError(t, store.ControlRequests().FailPending(t.Context(), applyID, storage.ControlOperationStop, "engine refused the stop"))

		_, outcome, err := store.ControlRequests().StopQueuedStart(t.Context(), stopSentAt(t, applyID, "late-operator", t1), true)
		require.NoError(t, err)
		assert.Equal(t, storage.QueuedStartNone, outcome)
		row := requireStopSentAt(t, store, applyID, t1)
		assert.Equal(t, storage.ControlRequestCompleted, row.Status)
		assert.Equal(t, "late-operator", row.RequestedBy)
		require.NoError(t, startSentAt(t, store, applyID, t2), "a start sent after the stop that took effect is admitted")
	})

	// StopQueuedStart_WritesNothingWithoutAQueuedStart verifies a stop on a
	// stopped apply with no start waiting records nothing when it carries no
	// sent time: there is nothing for it to stop, and it refuses no start.
	t.Run("StopQueuedStart_WritesNothingWithoutAQueuedStart", func(t *testing.T) {
		store := h.NewStorage(t)
		applyID := createControlRequestApply(t, store, "control_withdraw_none_db", "apply_control_withdraw_none")

		stop, outcome, err := store.ControlRequests().StopQueuedStart(t.Context(), stopRequest(applyID), true)
		require.NoError(t, err)
		assert.Equal(t, storage.QueuedStartNone, outcome)
		assert.Nil(t, stop)
		row, err := store.ControlRequests().GetByOperation(t.Context(), applyID, storage.ControlOperationStop)
		require.NoError(t, err)
		assert.Nil(t, row)
	})

	// RequestPending_ConcurrentFirstRequests verifies concurrent operator
	// requests for the same apply operation converge on one durable pending
	// row — exactly one caller creates it, every other caller observes the
	// same row as already pending — so retries and double-clicks do not
	// create extra work.
	// UpdateMetadata verifies a metadata rewrite lands on the request without
	// touching its status or timestamps, that an update returning nil writes
	// nothing, and that an apply with no such request reports it as not found.
	t.Run("UpdateMetadata", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		controls := store.ControlRequests()

		applyID := createControlRequestApply(t, store, "control_metadata_db", "apply_control_metadata")
		start, _, err := controls.RequestPending(ctx, &storage.ApplyControlRequest{
			ApplyID: applyID, Operation: storage.ControlOperationStart, Status: storage.ControlRequestPending,
			RequestedBy: "operator", Metadata: []byte(`{"started_count":1}`),
		})
		require.NoError(t, err)

		found, err := controls.UpdateMetadata(ctx, applyID, storage.ControlOperationStart, func(req *storage.ApplyControlRequest) ([]byte, error) {
			assert.JSONEq(t, `{"started_count":1}`, string(req.Metadata))
			return []byte(`{"started_count":1,"note":"seen"}`), nil
		})
		require.NoError(t, err)
		assert.True(t, found)
		updated, err := controls.GetByOperation(ctx, applyID, storage.ControlOperationStart)
		require.NoError(t, err)
		require.NotNil(t, updated)
		assert.JSONEq(t, `{"started_count":1,"note":"seen"}`, string(updated.Metadata))
		assert.Equal(t, storage.ControlRequestPending, updated.Status)
		assert.WithinDuration(t, start.UpdatedAt, updated.UpdatedAt, 0, "a metadata rewrite is not a change to the request")

		found, err = controls.UpdateMetadata(ctx, applyID, storage.ControlOperationStart, func(*storage.ApplyControlRequest) ([]byte, error) {
			return nil, nil
		})
		require.NoError(t, err)
		assert.True(t, found)
		unchanged, err := controls.GetByOperation(ctx, applyID, storage.ControlOperationStart)
		require.NoError(t, err)
		require.NotNil(t, unchanged)
		assert.JSONEq(t, `{"started_count":1,"note":"seen"}`, string(unchanged.Metadata))

		found, err = controls.UpdateMetadata(ctx, applyID, storage.ControlOperationStop, func(*storage.ApplyControlRequest) ([]byte, error) {
			t.Error("update ran for a request that does not exist")
			return nil, nil
		})
		require.NoError(t, err)
		assert.False(t, found)
	})

	// A cutover request's unknown-outcome stamp is written through
	// UpdateMetadata next to the binding the request already carries, is read
	// back by a later drive from the same row, and is cleared when the row is
	// re-armed for a new command, whose sends have all yet to be answered.
	t.Run("UpdateMetadata_StampsCutoverOutcomeUnknownUntilReArmed", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		controls := store.ControlRequests()
		const operationID int64 = 42

		applyID := createControlRequestApply(t, store, "control_unknown_db", "apply_control_unknown")
		sent, _, err := controls.RequestPending(ctx, &storage.ApplyControlRequest{
			ApplyID: applyID, Operation: storage.ControlOperationCutover, Status: storage.ControlRequestPending,
			RequestedBy: "operator", Metadata: storage.CutoverRequestMetadata(operationID),
		})
		require.NoError(t, err)

		since := time.Date(2026, 11, 4, 10, 0, 0, 0, time.UTC)
		found, err := controls.UpdateMetadata(ctx, applyID, storage.ControlOperationCutover, func(req *storage.ApplyControlRequest) ([]byte, error) {
			return req.WithCutoverOutcomeUnknownSince(operationID, since)
		})
		require.NoError(t, err)
		assert.True(t, found)

		stamped, err := controls.GetByOperation(ctx, applyID, storage.ControlOperationCutover)
		require.NoError(t, err)
		require.NotNil(t, stamped)
		bound, err := stamped.CutoverOperationID()
		require.NoError(t, err)
		assert.Equal(t, operationID, bound, "the stamp keeps the request bound to its operation")
		got, err := stamped.CutoverOutcomeUnknownSince(operationID)
		require.NoError(t, err)
		assert.WithinDuration(t, since, got, 0, "a later drive reads the stamp from the row")
		assert.Equal(t, sent.Revision, stamped.Revision, "a stamp is not a new command")

		require.NoError(t, controls.FailPending(ctx, applyID, storage.ControlOperationCutover, "unconfirmed"))
		rearmed, _, err := controls.RequestPending(ctx, &storage.ApplyControlRequest{
			ApplyID: applyID, Operation: storage.ControlOperationCutover, Status: storage.ControlRequestPending,
			RequestedBy: "operator", Metadata: storage.CutoverRequestMetadata(operationID),
		})
		require.NoError(t, err)
		assert.Equal(t, sent.Revision+1, rearmed.Revision)
		cleared, err := rearmed.CutoverOutcomeUnknownSince(operationID)
		require.NoError(t, err)
		assert.True(t, cleared.IsZero(), "re-arming the row for a new command clears the stamp")
		bound, err = rearmed.CutoverOperationID()
		require.NoError(t, err)
		assert.Equal(t, operationID, bound)
	})

	// RecordCommandOnObserved_RecordsOnTheObservedRequest verifies a command is
	// recorded on the request the caller read, keeping the request's status,
	// revision and the rest of its metadata, that only the latest command from
	// an origin is recorded, that a request which settled since the read still
	// takes the command so its re-send finds the request settled, and that an
	// apply with no such request is reported as missing.
	t.Run("RecordCommandOnObserved_RecordsOnTheObservedRequest", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		controls := store.ControlRequests()

		applyID := createControlRequestApply(t, store, "control_record_observed_db", "apply_control_record_observed")
		start, _, err := controls.RequestPending(ctx, &storage.ApplyControlRequest{
			ApplyID: applyID, Operation: storage.ControlOperationStart, Status: storage.ControlRequestPending,
			RequestedBy: "operator", Metadata: []byte(`{"started_count":1}`),
		})
		require.NoError(t, err)

		recordedCommand := func(req *storage.ApplyControlRequest) string {
			t.Helper()
			commandID, err := req.ControlCommandID()
			require.NoError(t, err)
			return commandID
		}

		record, err := controls.RecordCommandOnObserved(ctx, applyID, storage.ControlOperationStart, start.Revision, "7.1001")
		require.NoError(t, err)
		assert.Equal(t, storage.CommandRecorded, record.Outcome)
		require.NotNil(t, record.Request)
		assert.Equal(t, "7.1001", recordedCommand(record.Request))
		assert.Equal(t, storage.ControlRequestPending, record.Request.Status)
		assert.Equal(t, start.Revision, record.Request.Revision, "recording a command does not re-arm the request")
		assert.JSONEq(t, `{"started_count":1,"command_id":"7.1001"}`, string(record.Request.Metadata), "recording keeps the rest of the metadata")

		stored, err := controls.GetByOperation(ctx, applyID, storage.ControlOperationStart)
		require.NoError(t, err)
		require.NotNil(t, stored)
		assert.Equal(t, "7.1001", recordedCommand(stored))
		assert.Equal(t, start.Revision, stored.Revision)

		record, err = controls.RecordCommandOnObserved(ctx, applyID, storage.ControlOperationStart, start.Revision, "7.1002")
		require.NoError(t, err)
		assert.Equal(t, storage.CommandRecorded, record.Outcome, "a later command from the same origin replaces the recorded one")
		assert.Equal(t, "7.1002", recordedCommand(record.Request))

		record, err = controls.RecordCommandOnObserved(ctx, applyID, storage.ControlOperationStart, start.Revision, "7.1001")
		require.NoError(t, err)
		assert.Equal(t, storage.CommandKept, record.Outcome, "an earlier command does not replace a later one")
		assert.Equal(t, "7.1002", recordedCommand(record.Request))

		record, err = controls.RecordCommandOnObserved(ctx, applyID, storage.ControlOperationStart, start.Revision, "")
		require.NoError(t, err)
		assert.Equal(t, storage.CommandKept, record.Outcome, "a send that names no command records nothing")
		assert.Equal(t, "7.1002", recordedCommand(record.Request))

		require.NoError(t, controls.FailPending(ctx, applyID, storage.ControlOperationStart, "no stopped tasks to resume"))
		record, err = controls.RecordCommandOnObserved(ctx, applyID, storage.ControlOperationStart, start.Revision, "7.1003")
		require.NoError(t, err)
		assert.Equal(t, storage.CommandRecorded, record.Outcome, "a request that settled since the read still takes the command")
		assert.Equal(t, storage.ControlRequestFailed, record.Request.Status, "the caller answers with the outcome the request reached")
		assert.Equal(t, "no stopped tasks to resume", record.Request.ErrorMessage)
		assert.Equal(t, start.Revision, record.Request.Revision, "a settled request is not re-armed by recording")
		assert.Equal(t, "7.1003", recordedCommand(record.Request))

		record, err = controls.RecordCommandOnObserved(ctx, applyID, storage.ControlOperationStop, 1, "7.1001")
		require.NoError(t, err)
		assert.Equal(t, storage.CommandRequestMissing, record.Outcome)
		assert.Nil(t, record.Request)
	})

	// RecordCommandOnObserved_LeavesARequestReArmedSinceTheRead verifies a
	// request whose revision moved after the caller read it was re-armed by a
	// later command: the call reports that and never overwrites the later
	// request's command.
	t.Run("RecordCommandOnObserved_LeavesARequestReArmedSinceTheRead", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		controls := store.ControlRequests()

		applyID := createControlRequestApply(t, store, "control_record_moved_db", "apply_control_record_moved")
		metadata, err := storage.WithControlCommandID([]byte(`{"started_count":1}`), "7.1001")
		require.NoError(t, err)
		first, _, err := controls.RequestPending(ctx, &storage.ApplyControlRequest{
			ApplyID: applyID, Operation: storage.ControlOperationStart, Status: storage.ControlRequestPending,
			RequestedBy: "operator", Metadata: metadata,
		})
		require.NoError(t, err)
		require.NoError(t, controls.CompletePending(ctx, applyID, storage.ControlOperationStart))

		rearmedMetadata, err := storage.WithControlCommandID([]byte(`{"started_count":1}`), "7.1002")
		require.NoError(t, err)
		rearmed, _, err := controls.RequestPendingCommand(ctx, &storage.ApplyControlRequest{
			ApplyID: applyID, Operation: storage.ControlOperationStart, Status: storage.ControlRequestPending,
			RequestedBy: "operator", Metadata: rearmedMetadata,
		})
		require.NoError(t, err)
		require.Equal(t, first.Revision+1, rearmed.Revision)

		record, err := controls.RecordCommandOnObserved(ctx, applyID, storage.ControlOperationStart, first.Revision, "7.1003")
		require.NoError(t, err)
		assert.Equal(t, storage.CommandRevisionMoved, record.Outcome)
		require.NotNil(t, record.Request)
		assert.Equal(t, rearmed.Revision, record.Request.Revision)

		stored, err := controls.GetByOperation(ctx, applyID, storage.ControlOperationStart)
		require.NoError(t, err)
		require.NotNil(t, stored)
		commandID, err := stored.ControlCommandID()
		require.NoError(t, err)
		assert.Equal(t, "7.1002", commandID, "the re-armed request keeps the command that re-armed it")
		assert.Equal(t, storage.ControlRequestPending, stored.Status)
		assert.Equal(t, rearmed.Revision, stored.Revision)
	})

	t.Run("RequestPending_ConcurrentFirstRequests", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)

		applyID := createControlRequestApply(t, store, "control_concurrent_db", "apply_control_concurrent")
		const requestCount = 8
		type requestResult struct {
			req            *storage.ApplyControlRequest
			alreadyPending bool
			err            error
		}
		start := make(chan struct{})
		results := make(chan requestResult, requestCount)
		var wg sync.WaitGroup
		for range requestCount {
			wg.Go(func() {
				<-start
				req, alreadyPending, err := store.ControlRequests().RequestPending(ctx, &storage.ApplyControlRequest{
					ApplyID:     applyID,
					Operation:   storage.ControlOperationStart,
					Status:      storage.ControlRequestPending,
					RequestedBy: "operator",
					Metadata:    []byte(`{"started_count":1}`),
				})
				results <- requestResult{req: req, alreadyPending: alreadyPending, err: err}
			})
		}
		close(start)
		wg.Wait()
		close(results)

		var requestID int64
		var createdCount int
		var alreadyPendingCount int
		for result := range results {
			require.NoError(t, result.err)
			require.NotNil(t, result.req)
			assert.Equal(t, storage.ControlRequestPending, result.req.Status)
			if requestID == 0 {
				requestID = result.req.ID
			}
			assert.Equal(t, requestID, result.req.ID)
			if result.alreadyPending {
				alreadyPendingCount++
			} else {
				createdCount++
			}
		}
		assert.Equal(t, 1, createdCount)
		assert.Equal(t, requestCount-1, alreadyPendingCount)
	})

	// RequestPending_ResetsCompletedRequest verifies a fresh request after
	// the previous one settled reuses the durable row: it returns to pending
	// with the new requester and metadata and a cleared completion timestamp,
	// so a completed adjustment never pins the payload of a later one.
	t.Run("RequestPending_ResetsCompletedRequest", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)

		applyID := createControlRequestApply(t, store, "control_reset_db", "apply_control_reset")
		first, alreadyPending, err := store.ControlRequests().RequestPending(ctx, &storage.ApplyControlRequest{
			ApplyID:     applyID,
			Operation:   storage.ControlOperationStart,
			Status:      storage.ControlRequestPending,
			RequestedBy: "operator-a",
			Metadata:    []byte(`{"started_count":1}`),
		})
		require.NoError(t, err)
		require.False(t, alreadyPending)

		require.NoError(t, store.ControlRequests().CompletePending(ctx, applyID, storage.ControlOperationStart))

		second, alreadyPending, err := store.ControlRequests().RequestPending(ctx, &storage.ApplyControlRequest{
			ApplyID:     applyID,
			Operation:   storage.ControlOperationStart,
			Status:      storage.ControlRequestPending,
			RequestedBy: "operator-b",
			Metadata:    []byte(`{"started_count":2}`),
		})
		require.NoError(t, err)
		require.False(t, alreadyPending)

		assert.Equal(t, first.ID, second.ID)
		assert.Equal(t, storage.ControlRequestPending, second.Status)
		assert.Equal(t, "operator-b", second.RequestedBy)
		assert.Nil(t, second.CompletedAt)
		assert.JSONEq(t, `{"started_count":2}`, string(second.Metadata))
		// The re-armed row carries a new command. Re-arming within the same
		// second as the first request leaves the timestamps equal on dialects
		// that store them to the second, so the revision is what tells the two
		// commands apart.
		assert.Equal(t, first.Revision+1, second.Revision, "re-arming advances the revision")
	})

	// RequestPendingCommand_LeavesTheCommandsSettledRowSettled verifies a
	// request that names its operator command is recorded once per command:
	// a re-send while it is pending is the pending row, a re-send after it
	// failed returns the failed row unchanged instead of re-arming it, only a
	// new command re-arms the row, and a delayed send of an earlier command
	// after a newer one failed leaves the newer failure in place.
	t.Run("RequestPendingCommand_LeavesTheCommandsSettledRowSettled", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)

		applyID := createControlRequestApply(t, store, "control_command_db", "apply_control_command")
		send := func(commandID string) (*storage.ApplyControlRequest, bool) {
			t.Helper()
			metadata, err := storage.WithControlCommandID([]byte(`{"apply_operation_id":11}`), commandID)
			require.NoError(t, err)
			req, alreadyPending, err := store.ControlRequests().RequestPendingCommand(ctx, &storage.ApplyControlRequest{
				ApplyID:     applyID,
				Operation:   storage.ControlOperationCutover,
				Status:      storage.ControlRequestPending,
				RequestedBy: "tern-grpc",
				Metadata:    metadata,
			})
			require.NoError(t, err)
			require.NotNil(t, req)
			return req, alreadyPending
		}

		first, alreadyPending := send("7.0")
		require.False(t, alreadyPending)
		commandID, err := first.ControlCommandID()
		require.NoError(t, err)
		assert.Equal(t, "7.0", commandID)

		resent, alreadyPending := send("7.0")
		assert.True(t, alreadyPending, "a re-send while the command is pending is the pending request")
		assert.Equal(t, first.ID, resent.ID)

		require.NoError(t, store.ControlRequests().FailPending(ctx, applyID, storage.ControlOperationCutover, "engine refused the cutover"))

		afterFailure, alreadyPending := send("7.0")
		assert.False(t, alreadyPending)
		assert.Equal(t, storage.ControlRequestFailed, afterFailure.Status, "a re-send of a failed command returns the failure")
		assert.Equal(t, "engine refused the cutover", afterFailure.ErrorMessage)
		assert.Equal(t, first.Revision, afterFailure.Revision, "the failed command is not re-armed")
		stored, err := store.ControlRequests().GetByOperation(ctx, applyID, storage.ControlOperationCutover)
		require.NoError(t, err)
		require.NotNil(t, stored)
		assert.Equal(t, storage.ControlRequestFailed, stored.Status)

		next, alreadyPending := send("7.1")
		assert.False(t, alreadyPending)
		assert.Equal(t, storage.ControlRequestPending, next.Status, "a new command re-arms the row")
		assert.Equal(t, first.Revision+1, next.Revision)
		commandID, err = next.ControlCommandID()
		require.NoError(t, err)
		assert.Equal(t, "7.1", commandID)

		require.NoError(t, store.ControlRequests().FailPending(ctx, applyID, storage.ControlOperationCutover, "engine refused the second cutover"))

		delayed, alreadyPending := send("7.0")
		assert.False(t, alreadyPending)
		assert.Equal(t, storage.ControlRequestFailed, delayed.Status, "a delayed send of the earlier command returns the newer command's failure")
		assert.Equal(t, "engine refused the second cutover", delayed.ErrorMessage)
		assert.Equal(t, next.Revision, delayed.Revision, "a delayed send of the earlier command does not re-arm the row")
		commandID, err = delayed.ControlCommandID()
		require.NoError(t, err)
		assert.Equal(t, "7.1", commandID, "the row keeps the newer command")
		stored, err = store.ControlRequests().GetByOperation(ctx, applyID, storage.ControlOperationCutover)
		require.NoError(t, err)
		require.NotNil(t, stored)
		assert.Equal(t, storage.ControlRequestFailed, stored.Status)
		assert.Equal(t, next.Revision, stored.Revision)
	})

	// RequestPendingCommand_RecordsTheLatestCommandToJoinAPendingRow verifies
	// a command that joins a pending request is recorded on it when it is the
	// latest to reach it, without re-arming the request. Once the request
	// fails, a re-send of either command returns the failure instead of
	// re-arming the request, and only a new command re-arms it.
	t.Run("RequestPendingCommand_RecordsTheLatestCommandToJoinAPendingRow", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)

		applyID := createControlRequestApply(t, store, "control_joined_command_db", "apply_control_joined_command")
		send := func(commandID string) (*storage.ApplyControlRequest, bool) {
			t.Helper()
			metadata, err := storage.WithControlCommandID([]byte(`{"apply_operation_id":11}`), commandID)
			require.NoError(t, err)
			req, alreadyPending, err := store.ControlRequests().RequestPendingCommand(ctx, &storage.ApplyControlRequest{
				ApplyID:     applyID,
				Operation:   storage.ControlOperationRevert,
				Status:      storage.ControlRequestPending,
				RequestedBy: "octocat",
				Metadata:    metadata,
			})
			require.NoError(t, err)
			require.NotNil(t, req)
			return req, alreadyPending
		}
		recordedCommand := func(req *storage.ApplyControlRequest) string {
			t.Helper()
			commandID, err := req.ControlCommandID()
			require.NoError(t, err)
			return commandID
		}

		first, alreadyPending := send("7.1001")
		require.False(t, alreadyPending)

		joined, alreadyPending := send("7.1002")
		assert.True(t, alreadyPending, "a later command while the request is pending joins it")
		assert.Equal(t, first.ID, joined.ID)
		assert.Equal(t, storage.ControlRequestPending, joined.Status)
		assert.Equal(t, first.Revision, joined.Revision, "joining does not re-arm the request")
		assert.Equal(t, "7.1002", recordedCommand(joined), "the request records the latest command to join it")
		assert.JSONEq(t, `{"apply_operation_id":11,"command_id":"7.1002"}`, string(joined.Metadata), "recording the command keeps the rest of the metadata")

		delayed, alreadyPending := send("7.1001")
		assert.True(t, alreadyPending)
		assert.Equal(t, "7.1002", recordedCommand(delayed), "a delayed earlier command does not replace the later one")

		// The driver settles the request it read before the join, at that
		// revision: recording a joiner does not move the fence it settles by.
		settled, err := store.ControlRequests().SettlePendingRevision(ctx, first, storage.ControlRequestFailed, "engine refused the revert")
		require.NoError(t, err)
		require.True(t, settled, "joining a pending request keeps the revision the driver settles against")

		for _, commandID := range []string{"7.1002", "7.1001"} {
			resent, alreadyPending := send(commandID)
			assert.False(t, alreadyPending)
			assert.Equal(t, storage.ControlRequestFailed, resent.Status, "a re-send of %s returns the failure", commandID)
			assert.Equal(t, first.Revision, resent.Revision, "a re-send of %s does not re-arm the request", commandID)
		}

		next, alreadyPending := send("7.1003")
		assert.False(t, alreadyPending)
		assert.Equal(t, storage.ControlRequestPending, next.Status, "a new command re-arms the request")
		assert.Equal(t, first.Revision+1, next.Revision)
		assert.Equal(t, "7.1003", recordedCommand(next))
	})

	// RequestPendingCommand_RecordsACommandThatJoinsARequestWithNone verifies
	// a command that joins a pending request recorded without one, such as a
	// retry from the CLI, is recorded on it, so once the request fails a
	// re-send of that command returns the failure instead of re-arming it.
	t.Run("RequestPendingCommand_RecordsACommandThatJoinsARequestWithNone", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)

		applyID := createControlRequestApply(t, store, "control_join_commandless_db", "apply_control_join_commandless")
		first, alreadyPending, err := store.ControlRequests().RequestPending(ctx, &storage.ApplyControlRequest{
			ApplyID:     applyID,
			Operation:   storage.ControlOperationRelease,
			Status:      storage.ControlRequestPending,
			RequestedBy: "cli-operator",
		})
		require.NoError(t, err)
		require.False(t, alreadyPending)

		metadata, err := storage.WithControlCommandID(nil, "7.1002")
		require.NoError(t, err)
		send := func() (*storage.ApplyControlRequest, bool) {
			t.Helper()
			req, alreadyPending, err := store.ControlRequests().RequestPendingCommand(ctx, &storage.ApplyControlRequest{
				ApplyID:     applyID,
				Operation:   storage.ControlOperationRelease,
				Status:      storage.ControlRequestPending,
				RequestedBy: "octocat",
				Metadata:    metadata,
			})
			require.NoError(t, err)
			require.NotNil(t, req)
			return req, alreadyPending
		}

		joined, alreadyPending := send()
		assert.True(t, alreadyPending)
		assert.Equal(t, first.Revision, joined.Revision, "joining does not re-arm the request")
		commandID, err := joined.ControlCommandID()
		require.NoError(t, err)
		assert.Equal(t, "7.1002", commandID, "the request records the command that joined it")

		require.NoError(t, store.ControlRequests().FailPending(ctx, applyID, storage.ControlOperationRelease, "deployment eu-west is still failing"))

		resent, alreadyPending := send()
		assert.False(t, alreadyPending)
		assert.Equal(t, storage.ControlRequestFailed, resent.Status, "a re-send of the joining command returns the failure")
		assert.Equal(t, first.Revision, resent.Revision, "a re-send of the joining command does not re-arm the request")
	})

	// RequestPendingCommand_ConcurrentJoinsAreAllAnswered verifies commands
	// from one origin that join a pending request at the same time, as on
	// several pods, are each answered once it settles: the row lock orders the
	// joins and the request ends up recording the latest of them, which
	// answers every earlier one. A re-send of any of them then returns the
	// failure instead of re-arming the request.
	t.Run("RequestPendingCommand_ConcurrentJoinsAreAllAnswered", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)

		applyID := createControlRequestApply(t, store, "control_concurrent_join_db", "apply_control_concurrent_join")
		send := func(commandID string) (*storage.ApplyControlRequest, bool, error) {
			metadata, err := storage.WithControlCommandID(nil, commandID)
			if err != nil {
				return nil, false, err
			}
			return store.ControlRequests().RequestPendingCommand(ctx, &storage.ApplyControlRequest{
				ApplyID:     applyID,
				Operation:   storage.ControlOperationRevert,
				Status:      storage.ControlRequestPending,
				RequestedBy: "octocat",
				Metadata:    metadata,
			})
		}

		first, alreadyPending, err := send("7.1001")
		require.NoError(t, err)
		require.False(t, alreadyPending)

		joiners := []string{"7.1002", "7.1003", "7.1004", "7.1005", "7.1006", "7.1007", "7.1008"}
		start := make(chan struct{})
		errs := make(chan error, len(joiners))
		var wg sync.WaitGroup
		for _, commandID := range joiners {
			wg.Go(func() {
				<-start
				req, alreadyPending, err := send(commandID)
				switch {
				case err != nil:
					errs <- fmt.Errorf("join %s: %w", commandID, err)
				case !alreadyPending || req.Revision != first.Revision:
					errs <- fmt.Errorf("join %s re-armed the request: already pending %t, revision %d", commandID, alreadyPending, req.Revision)
				}
			})
		}
		close(start)
		wg.Wait()
		close(errs)
		for err := range errs {
			require.NoError(t, err)
		}

		stored, err := store.ControlRequests().GetByOperation(ctx, applyID, storage.ControlOperationRevert)
		require.NoError(t, err)
		commandID, err := stored.ControlCommandID()
		require.NoError(t, err)
		assert.Equal(t, "7.1008", commandID, "the request records the latest command to join it, whatever order the joins committed in")

		require.NoError(t, store.ControlRequests().FailPending(ctx, applyID, storage.ControlOperationRevert, "engine refused the revert"))

		for _, commandID := range append([]string{"7.1001"}, joiners...) {
			resent, alreadyPending, err := send(commandID)
			require.NoError(t, err)
			assert.False(t, alreadyPending)
			assert.Equal(t, storage.ControlRequestFailed, resent.Status, "a re-send of %s returns the failure", commandID)
			assert.Equal(t, first.Revision, resent.Revision, "a re-send of %s does not re-arm the request", commandID)
		}
	})

	// RequestPendingCommand_DoesNotRecordACommandForOtherOperations verifies a
	// command for other operations than the pending cutover is bound to is not
	// recorded on it. The caller refuses that command, so once the pending
	// cutover settles, a re-send of it re-arms the request for its own
	// operations rather than reading the other cutover's outcome as its own.
	t.Run("RequestPendingCommand_DoesNotRecordACommandForOtherOperations", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)

		applyID := createControlRequestApply(t, store, "control_other_ops_command_db", "apply_control_other_ops_command")
		send := func(commandID string, operationID int64) (*storage.ApplyControlRequest, bool) {
			t.Helper()
			binding, err := storage.CutoverRequestSetMetadata([]int64{operationID})
			require.NoError(t, err)
			metadata, err := storage.WithControlCommandID(binding, commandID)
			require.NoError(t, err)
			req, alreadyPending, err := store.ControlRequests().RequestPendingCommand(ctx, &storage.ApplyControlRequest{
				ApplyID:     applyID,
				Operation:   storage.ControlOperationCutover,
				Status:      storage.ControlRequestPending,
				RequestedBy: "octocat",
				Metadata:    metadata,
			})
			require.NoError(t, err)
			require.NotNil(t, req)
			return req, alreadyPending
		}

		first, alreadyPending := send("7.1001", 11)
		require.False(t, alreadyPending)

		other, alreadyPending := send("7.1002", 12)
		assert.True(t, alreadyPending, "the store returns the pending request for the caller to refuse")
		commandID, err := other.ControlCommandID()
		require.NoError(t, err)
		assert.Equal(t, "7.1001", commandID, "a command for other operations is not recorded on the pending request")

		require.NoError(t, store.ControlRequests().CompletePending(ctx, applyID, storage.ControlOperationCutover))

		resent, alreadyPending := send("7.1002", 12)
		assert.False(t, alreadyPending)
		assert.Equal(t, storage.ControlRequestPending, resent.Status, "the refused command's re-send re-arms the request for its own operations")
		assert.Equal(t, first.Revision+1, resent.Revision)
		boundTo, err := resent.CutoverOperationIDs()
		require.NoError(t, err)
		assert.Equal(t, []int64{12}, boundTo)
	})

	// RequestPending_KeepsTheRecordedCommandWhenReArmed verifies a re-arm that
	// names no command, such as a retry from the CLI, keeps the command the
	// request carries, so a later re-send of that command returns the retry's
	// outcome instead of re-arming the request again.
	t.Run("RequestPending_KeepsTheRecordedCommandWhenReArmed", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)

		applyID := createControlRequestApply(t, store, "control_rearm_command_db", "apply_control_rearm_command")
		commandMetadata, err := storage.WithControlCommandID(nil, "7.1001")
		require.NoError(t, err)
		sendCommand := func() (*storage.ApplyControlRequest, bool) {
			t.Helper()
			req, alreadyPending, err := store.ControlRequests().RequestPendingCommand(ctx, &storage.ApplyControlRequest{
				ApplyID:     applyID,
				Operation:   storage.ControlOperationRevert,
				Status:      storage.ControlRequestPending,
				RequestedBy: "octocat",
				Metadata:    commandMetadata,
			})
			require.NoError(t, err)
			require.NotNil(t, req)
			return req, alreadyPending
		}

		first, alreadyPending := sendCommand()
		require.False(t, alreadyPending)
		require.NoError(t, store.ControlRequests().FailPending(ctx, applyID, storage.ControlOperationRevert, "engine refused the revert"))

		retried, alreadyPending, err := store.ControlRequests().RequestPending(ctx, &storage.ApplyControlRequest{
			ApplyID:     applyID,
			Operation:   storage.ControlOperationRevert,
			Status:      storage.ControlRequestPending,
			RequestedBy: "cli-operator",
		})
		require.NoError(t, err)
		require.False(t, alreadyPending)
		assert.Equal(t, storage.ControlRequestPending, retried.Status, "a retry from the CLI re-arms the request")
		assert.Equal(t, first.Revision+1, retried.Revision)
		commandID, err := retried.ControlCommandID()
		require.NoError(t, err)
		assert.Equal(t, "7.1001", commandID, "the re-armed request keeps the command it carried")

		require.NoError(t, store.ControlRequests().FailPending(ctx, applyID, storage.ControlOperationRevert, "engine refused the retried revert"))

		resent, alreadyPending := sendCommand()
		assert.False(t, alreadyPending)
		assert.Equal(t, storage.ControlRequestFailed, resent.Status, "a re-send of the command returns the retry's failure")
		assert.Equal(t, "engine refused the retried revert", resent.ErrorMessage)
		assert.Equal(t, retried.Revision, resent.Revision, "a re-send of the command does not re-arm the request")
	})

	// CompletePending verifies the happy-path resolution: a pending request
	// is visible through GetPending until completed, after which GetPending
	// hides it and GetByOperation shows the settled row with its completion
	// timestamp.
	t.Run("CompletePending", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)

		applyID := createControlRequestApply(t, store, "control_complete_db", "apply_control_complete")
		created, alreadyPending, err := store.ControlRequests().RequestPending(ctx, &storage.ApplyControlRequest{
			ApplyID:   applyID,
			Operation: storage.ControlOperationStart,
			Status:    storage.ControlRequestPending,
			Metadata:  []byte(`{}`),
		})
		require.NoError(t, err)
		require.False(t, alreadyPending)

		pending, err := store.ControlRequests().GetPending(ctx, applyID, storage.ControlOperationStart)
		require.NoError(t, err)
		require.NotNil(t, pending)
		assert.Equal(t, created.ID, pending.ID)

		require.NoError(t, store.ControlRequests().CompletePending(ctx, applyID, storage.ControlOperationStart))

		pending, err = store.ControlRequests().GetPending(ctx, applyID, storage.ControlOperationStart)
		require.NoError(t, err)
		assert.Nil(t, pending)

		completed, err := store.ControlRequests().GetByOperation(ctx, applyID, storage.ControlOperationStart)
		require.NoError(t, err)
		require.NotNil(t, completed)
		assert.Equal(t, created.ID, completed.ID)
		assert.Equal(t, storage.ControlRequestCompleted, completed.Status)
		assert.NotNil(t, completed.CompletedAt)
	})

	// FailPending verifies the failure resolution: the pending row settles as
	// failed with the error message and completion timestamp recorded, and
	// GetPending no longer returns it.
	t.Run("FailPending", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)

		applyID := createControlRequestApply(t, store, "control_fail_db", "apply_control_fail")
		created, alreadyPending, err := store.ControlRequests().RequestPending(ctx, &storage.ApplyControlRequest{
			ApplyID:   applyID,
			Operation: storage.ControlOperationStart,
			Status:    storage.ControlRequestPending,
			Metadata:  []byte(`{}`),
		})
		require.NoError(t, err)
		require.False(t, alreadyPending)

		require.NoError(t, store.ControlRequests().FailPending(ctx, applyID, storage.ControlOperationStart, "remote start failed"))

		pending, err := store.ControlRequests().GetPending(ctx, applyID, storage.ControlOperationStart)
		require.NoError(t, err)
		assert.Nil(t, pending)

		failed, err := store.ControlRequests().GetByOperation(ctx, applyID, storage.ControlOperationStart)
		require.NoError(t, err)
		require.NotNil(t, failed)
		assert.Equal(t, created.ID, failed.ID)
		assert.Equal(t, storage.ControlRequestFailed, failed.Status)
		assert.Equal(t, "remote start failed", failed.ErrorMessage)
		assert.NotNil(t, failed.CompletedAt)
	})

	// A refusal reason past the column's width is stored cut to fit, whether
	// the pending request is failed by operation or by the revision a writer
	// evaluated, so the request resolves instead of staying pending (CO-2).
	t.Run("FailPending_PastColumnWidth_IsCutToFit", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)

		lock := CreateLock(t, store, "control_fail_long_db", storage.DatabaseTypeMySQL)
		apply := CreateClaimedApply(t, store, lock, "apply_control_fail_long", 804, "current-driver")
		ownedCtx := storage.WithApplyLease(ctx, storage.ApplyLease{
			ApplyID: apply.ID, Owner: apply.LeaseOwner, Token: apply.LeaseToken,
		})
		request := func(operation storage.ControlOperation) *storage.ApplyControlRequest {
			t.Helper()
			req, alreadyPending, err := store.ControlRequests().RequestPending(ctx, &storage.ApplyControlRequest{
				ApplyID:     apply.ID,
				Operation:   operation,
				Status:      storage.ControlRequestPending,
				RequestedBy: "operator",
				Metadata:    []byte(`{}`),
			})
			require.NoError(t, err)
			require.False(t, alreadyPending)
			return req
		}
		assertFailed := func(operation storage.ControlOperation, msg string) {
			t.Helper()
			failed, err := store.ControlRequests().GetByOperation(ctx, apply.ID, operation)
			require.NoError(t, err)
			require.NotNil(t, failed)
			assert.Equal(t, storage.ControlRequestFailed, failed.Status, msg)
			assertStoredMessage(t, overLongFailureMessageStored, failed.ErrorMessage, msg)
		}

		request(storage.ControlOperationStop)
		require.NoError(t, store.ControlRequests().FailPending(ctx, apply.ID, storage.ControlOperationStop, overLongFailureMessage),
			"failing a pending request without a lease with a long reason is stored")
		assertFailed(storage.ControlOperationStop, "failed without a lease")

		request(storage.ControlOperationCancel)
		require.NoError(t, store.ControlRequests().FailPending(ownedCtx, apply.ID, storage.ControlOperationCancel, overLongFailureMessage),
			"failing a pending request under the lease with a long reason is stored")
		assertFailed(storage.ControlOperationCancel, "failed under the lease")

		cutover := request(storage.ControlOperationCutover)
		settled, err := store.ControlRequests().SettlePendingRevision(ownedCtx, cutover, storage.ControlRequestFailed, overLongFailureMessage)
		require.NoError(t, err, "settling a revision as failed with a long reason is stored")
		assert.True(t, settled)
		assertFailed(storage.ControlOperationCutover, "settled by revision")
	})

	// SettlePendingRevision_SettlesOnlyTheCommandItWasGiven verifies a writer
	// that evaluated one command cannot settle a later command re-armed on the
	// same row: the stale revision settles nothing, under a lease or without
	// one, and the current revision settles as asked.
	t.Run("SettlePendingRevision_SettlesOnlyTheCommandItWasGiven", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)

		lock := CreateLock(t, store, "control_revision_db", storage.DatabaseTypeMySQL)
		apply := CreateClaimedApply(t, store, lock, "apply_control_revision", 803, "current-driver")
		ownedCtx := storage.WithApplyLease(ctx, storage.ApplyLease{
			ApplyID: apply.ID, Owner: apply.LeaseOwner, Token: apply.LeaseToken,
		})
		request := func(requestedBy string) *storage.ApplyControlRequest {
			t.Helper()
			req, alreadyPending, err := store.ControlRequests().RequestPending(ctx, &storage.ApplyControlRequest{
				ApplyID:     apply.ID,
				Operation:   storage.ControlOperationCutover,
				Status:      storage.ControlRequestPending,
				RequestedBy: requestedBy,
				Metadata:    []byte(`{}`),
			})
			require.NoError(t, err)
			require.False(t, alreadyPending)
			return req
		}

		first := request("operator-a")
		settled, err := store.ControlRequests().SettlePendingRevision(ownedCtx, first, storage.ControlRequestCompleted, "")
		require.NoError(t, err)
		assert.True(t, settled, "the current revision settles")

		second := request("operator-b")
		require.Equal(t, first.ID, second.ID)
		require.Equal(t, first.Revision+1, second.Revision)

		for name, writeCtx := range map[string]context.Context{"lease": ownedCtx, "no lease": ctx} {
			settled, err = store.ControlRequests().SettlePendingRevision(writeCtx, first, storage.ControlRequestFailed, "stale outcome")
			require.NoError(t, err, name)
			assert.False(t, settled, "%s: an earlier revision settles nothing", name)
		}
		pending, err := store.ControlRequests().GetPending(ctx, apply.ID, storage.ControlOperationCutover)
		require.NoError(t, err)
		require.NotNil(t, pending, "the later command stays pending")
		assert.Equal(t, second.Revision, pending.Revision)
		assert.Equal(t, "operator-b", pending.RequestedBy)
		assert.Empty(t, pending.ErrorMessage)

		settled, err = store.ControlRequests().SettlePendingRevision(ownedCtx, second, storage.ControlRequestFailed, "cutover reached 1 of the 2 operations it was sent for")
		require.NoError(t, err)
		assert.True(t, settled)
		failed, err := store.ControlRequests().GetByOperation(ctx, apply.ID, storage.ControlOperationCutover)
		require.NoError(t, err)
		require.NotNil(t, failed)
		assert.Equal(t, storage.ControlRequestFailed, failed.Status)
		assert.Equal(t, "cutover reached 1 of the 2 operations it was sent for", failed.ErrorMessage)
		assert.NotNil(t, failed.CompletedAt)

		staleCtx := storage.WithApplyLease(ctx, storage.ApplyLease{
			ApplyID: apply.ID, Owner: "old-driver", Token: "stale-token",
		})
		third := request("operator-c")
		_, err = store.ControlRequests().SettlePendingRevision(staleCtx, third, storage.ControlRequestCompleted, "")
		require.ErrorIs(t, err, storage.ErrApplyLeaseLost, "a stale lease fails closed")
	})

	// LeaseGuardsPendingResolution verifies resolving a pending request is
	// apply-lease-guarded: a caller holding a stale lease fails closed with
	// ErrApplyLeaseLost and the request stays pending, while the current
	// lease holder resolves it. The lease is established through the driver
	// claim path, so the guard is exercised exactly as a drive exercises it.
	t.Run("LeaseGuardsPendingResolution", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)

		lock := CreateLock(t, store, "control_lease_db", storage.DatabaseTypeMySQL)
		apply := CreateClaimedApply(t, store, lock, "apply_control_lease", 802, "current-driver")

		created, alreadyPending, err := store.ControlRequests().RequestPending(ctx, &storage.ApplyControlRequest{
			ApplyID:   apply.ID,
			Operation: storage.ControlOperationStart,
			Status:    storage.ControlRequestPending,
			Metadata:  []byte(`{}`),
		})
		require.NoError(t, err)
		require.False(t, alreadyPending)

		staleCtx := storage.WithApplyLease(ctx, storage.ApplyLease{
			ApplyID: apply.ID, Owner: "old-driver", Token: "stale-token",
		})
		require.ErrorIs(t, store.ControlRequests().CompletePending(staleCtx, apply.ID, storage.ControlOperationStart), storage.ErrApplyLeaseLost)
		require.ErrorIs(t, store.ControlRequests().FailPending(staleCtx, apply.ID, storage.ControlOperationStart, "stale failure"), storage.ErrApplyLeaseLost)

		pending, err := store.ControlRequests().GetPending(ctx, apply.ID, storage.ControlOperationStart)
		require.NoError(t, err)
		require.NotNil(t, pending, "a stale lease must not resolve the pending request")
		assert.Equal(t, created.ID, pending.ID)

		ownedCtx := storage.WithApplyLease(ctx, storage.ApplyLease{
			ApplyID: apply.ID, Owner: apply.LeaseOwner, Token: apply.LeaseToken,
		})
		require.NoError(t, store.ControlRequests().CompletePending(ownedCtx, apply.ID, storage.ControlOperationStart))

		completed, err := store.ControlRequests().GetByOperation(ctx, apply.ID, storage.ControlOperationStart)
		require.NoError(t, err)
		require.NotNil(t, completed)
		assert.Equal(t, storage.ControlRequestCompleted, completed.Status)
	})

	// RequestPending_ReleaseLatchIdempotent verifies a release is a one-way
	// latch: requesting it twice (an operator double-click or a retried
	// release call) converges on the single durable row rather than creating
	// extra control work.
	t.Run("RequestPending_ReleaseLatchIdempotent", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)

		applyID := createControlRequestApply(t, store, "control_release_db", "apply_control_release")
		first, alreadyPending, err := store.ControlRequests().RequestPending(ctx, &storage.ApplyControlRequest{
			ApplyID:     applyID,
			Operation:   storage.ControlOperationRelease,
			Status:      storage.ControlRequestPending,
			RequestedBy: "operator-a",
			Metadata:    []byte(`{}`),
		})
		require.NoError(t, err)
		require.False(t, alreadyPending)

		second, alreadyPending, err := store.ControlRequests().RequestPending(ctx, &storage.ApplyControlRequest{
			ApplyID:     applyID,
			Operation:   storage.ControlOperationRelease,
			Status:      storage.ControlRequestPending,
			RequestedBy: "operator-b",
			Metadata:    []byte(`{}`),
		})
		require.NoError(t, err)
		require.True(t, alreadyPending)
		assert.Equal(t, first.ID, second.ID)
	})

	// GetByOperation_ReturnsRegardlessOfStatus verifies GetByOperation reads
	// the latch regardless of status, so callers can observe a completed (or
	// failed) release that GetPending hides. The release latch holds a paused
	// rollout open while pending or completed, matching
	// ApplyControlRequest.ReleasesPausedRollout.
	t.Run("GetByOperation_ReturnsRegardlessOfStatus", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)

		applyID := createControlRequestApply(t, store, "control_get_by_op_db", "apply_control_get_by_op")

		none, err := store.ControlRequests().GetByOperation(ctx, applyID, storage.ControlOperationRelease)
		require.NoError(t, err)
		assert.Nil(t, none)

		created, _, err := store.ControlRequests().RequestPending(ctx, &storage.ApplyControlRequest{
			ApplyID:   applyID,
			Operation: storage.ControlOperationRelease,
			Status:    storage.ControlRequestPending,
			Metadata:  []byte(`{}`),
		})
		require.NoError(t, err)

		pending, err := store.ControlRequests().GetByOperation(ctx, applyID, storage.ControlOperationRelease)
		require.NoError(t, err)
		require.NotNil(t, pending)
		assert.Equal(t, created.ID, pending.ID)
		assert.Equal(t, storage.ControlRequestPending, pending.Status)
		assert.True(t, pending.ReleasesPausedRollout())

		require.NoError(t, store.ControlRequests().CompletePending(ctx, applyID, storage.ControlOperationRelease))

		gone, err := store.ControlRequests().GetPending(ctx, applyID, storage.ControlOperationRelease)
		require.NoError(t, err)
		assert.Nil(t, gone)

		completed, err := store.ControlRequests().GetByOperation(ctx, applyID, storage.ControlOperationRelease)
		require.NoError(t, err)
		require.NotNil(t, completed)
		assert.Equal(t, created.ID, completed.ID)
		assert.Equal(t, storage.ControlRequestCompleted, completed.Status)
		assert.True(t, completed.ReleasesPausedRollout())
	})

	// GetByOperation_FailedReleaseDoesNotLatch verifies a failed release does
	// not latch the rollout open: GetByOperation still returns the row for
	// audit, but ReleasesPausedRollout reports false so the rollout stays
	// paused until a fresh release succeeds.
	t.Run("GetByOperation_FailedReleaseDoesNotLatch", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)

		applyID := createControlRequestApply(t, store, "control_failed_release_db", "apply_control_failed_release")
		_, _, err := store.ControlRequests().RequestPending(ctx, &storage.ApplyControlRequest{
			ApplyID:   applyID,
			Operation: storage.ControlOperationRelease,
			Status:    storage.ControlRequestPending,
			Metadata:  []byte(`{}`),
		})
		require.NoError(t, err)
		require.NoError(t, store.ControlRequests().FailPending(ctx, applyID, storage.ControlOperationRelease, "remote release failed"))

		failed, err := store.ControlRequests().GetByOperation(ctx, applyID, storage.ControlOperationRelease)
		require.NoError(t, err)
		require.NotNil(t, failed)
		assert.Equal(t, storage.ControlRequestFailed, failed.Status)
		assert.Equal(t, "remote release failed", failed.ErrorMessage)
		assert.False(t, failed.ReleasesPausedRollout())
	})

	// ListSettled verifies the audit read over resolved requests: an apply
	// with no settled requests returns an empty result, only completed and
	// failed rows are included — a pending request is live work, not audit
	// history — and rows come back ordered by operation.
	t.Run("ListSettled", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)

		applyID := createControlRequestApply(t, store, "control_settled_db", "apply_control_settled")

		settled, err := store.ControlRequests().ListSettled(ctx, applyID)
		require.NoError(t, err)
		assert.Empty(t, settled)

		// A completed stop, a failed start, and a still-pending release.
		_, _, err = store.ControlRequests().RequestPending(ctx, &storage.ApplyControlRequest{
			ApplyID: applyID, Operation: storage.ControlOperationStop,
			Status: storage.ControlRequestPending, Metadata: []byte(`{}`),
		})
		require.NoError(t, err)
		require.NoError(t, store.ControlRequests().CompletePending(ctx, applyID, storage.ControlOperationStop))

		_, _, err = store.ControlRequests().RequestPending(ctx, &storage.ApplyControlRequest{
			ApplyID: applyID, Operation: storage.ControlOperationStart,
			Status: storage.ControlRequestPending, Metadata: []byte(`{}`),
		})
		require.NoError(t, err)
		require.NoError(t, store.ControlRequests().FailPending(ctx, applyID, storage.ControlOperationStart, "remote start failed"))

		_, _, err = store.ControlRequests().RequestPending(ctx, &storage.ApplyControlRequest{
			ApplyID: applyID, Operation: storage.ControlOperationRelease,
			Status: storage.ControlRequestPending, Metadata: []byte(`{}`),
		})
		require.NoError(t, err)

		settled, err = store.ControlRequests().ListSettled(ctx, applyID)
		require.NoError(t, err)
		require.Len(t, settled, 2, "a pending request is not settled")
		assert.Equal(t, storage.ControlOperationStart, settled[0].Operation)
		assert.Equal(t, storage.ControlRequestFailed, settled[0].Status)
		assert.Equal(t, "remote start failed", settled[0].ErrorMessage)
		assert.Equal(t, storage.ControlOperationStop, settled[1].Operation)
		assert.Equal(t, storage.ControlRequestCompleted, settled[1].Status)
	})

	// ListByApply verifies the read progress reports command outcomes from:
	// every request of the apply, whatever its status, once each, ordered by
	// operation, and none of another apply's.
	t.Run("ListByApply", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)

		applyID := createControlRequestApply(t, store, "control_by_apply_db", "apply_control_by_apply")
		otherID := createControlRequestApply(t, store, "control_by_apply_other_db", "apply_control_by_apply_other")

		requests, err := store.ControlRequests().ListByApply(ctx, applyID)
		require.NoError(t, err)
		assert.Empty(t, requests)

		for _, op := range []storage.ControlOperation{storage.ControlOperationStop, storage.ControlOperationCancel} {
			_, _, err = store.ControlRequests().RequestPending(ctx, &storage.ApplyControlRequest{
				ApplyID: applyID, Operation: op, Status: storage.ControlRequestPending, Metadata: []byte(`{}`),
			})
			require.NoError(t, err)
		}
		require.NoError(t, store.ControlRequests().FailPending(ctx, applyID, storage.ControlOperationCancel, "cancel declined"))
		_, _, err = store.ControlRequests().RequestPending(ctx, &storage.ApplyControlRequest{
			ApplyID: otherID, Operation: storage.ControlOperationStart, Status: storage.ControlRequestPending, Metadata: []byte(`{}`),
		})
		require.NoError(t, err)

		requests, err = store.ControlRequests().ListByApply(ctx, applyID)
		require.NoError(t, err)
		require.Len(t, requests, 2, "a pending and a settled request, and none of another apply's")
		assert.Equal(t, storage.ControlOperationCancel, requests[0].Operation)
		assert.Equal(t, storage.ControlRequestFailed, requests[0].Status)
		assert.Equal(t, "cancel declined", requests[0].ErrorMessage)
		assert.Equal(t, storage.ControlOperationStop, requests[1].Operation)
		assert.Equal(t, storage.ControlRequestPending, requests[1].Status)
	})

	// ListPending verifies the read a drive makes on every poll: an apply with
	// nothing pending returns an empty result, only pending rows are included,
	// another apply's pending request is not, and rows come back ordered by
	// operation.
	t.Run("ListPending", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)

		applyID := createControlRequestApply(t, store, "control_pending_list_db", "apply_control_pending_list")
		otherApplyID := createControlRequestApply(t, store, "control_pending_list_other_db", "apply_control_pending_list_other")

		pending, err := store.ControlRequests().ListPending(ctx, applyID)
		require.NoError(t, err)
		assert.Empty(t, pending)

		request := func(applyID int64, operation storage.ControlOperation) {
			t.Helper()
			_, _, err := store.ControlRequests().RequestPending(ctx, &storage.ApplyControlRequest{
				ApplyID: applyID, Operation: operation,
				Status: storage.ControlRequestPending, Metadata: []byte(`{}`),
			})
			require.NoError(t, err)
		}
		// A pending stop and cutover, a completed start, and another apply's
		// pending cancel.
		request(applyID, storage.ControlOperationStop)
		request(applyID, storage.ControlOperationCutover)
		request(applyID, storage.ControlOperationStart)
		require.NoError(t, store.ControlRequests().CompletePending(ctx, applyID, storage.ControlOperationStart))
		request(otherApplyID, storage.ControlOperationCancel)

		pending, err = store.ControlRequests().ListPending(ctx, applyID)
		require.NoError(t, err)
		require.Len(t, pending, 2, "a completed request and another apply's request are not pending here")
		assert.Equal(t, storage.ControlOperationCutover, pending[0].Operation)
		assert.Equal(t, storage.ControlRequestPending, pending[0].Status)
		assert.Equal(t, applyID, pending[0].ApplyID)
		assert.Equal(t, storage.ControlOperationStop, pending[1].Operation)
		assert.Equal(t, storage.ControlRequestPending, pending[1].Status)
		assert.Equal(t, applyID, pending[1].ApplyID)
	})

	// RecordRemoteFailure_CreatesFailedRowWhenMissing verifies mirroring a
	// rejection this plane never queued: the mirror creates a failed row
	// carrying the reported error and the mirrored-rejection marker, so the
	// operator notice survives even though no local request lifecycle owns
	// the row.
	t.Run("RecordRemoteFailure_CreatesFailedRowWhenMissing", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)

		applyID := createControlRequestApply(t, store, "control_mirror_create_db", "apply_control_mirror_create")
		changed, err := store.ControlRequests().RecordRemoteFailure(ctx, &storage.ApplyControlRequest{
			ApplyID:      applyID,
			Operation:    storage.ControlOperationCutover,
			RequestedBy:  storage.ForwardingControlRequestCaller,
			ErrorMessage: "remote cutover rejected",
		})
		require.NoError(t, err)
		assert.True(t, changed, "a first-seen rejection must be recorded")

		row, err := store.ControlRequests().GetByOperation(ctx, applyID, storage.ControlOperationCutover)
		require.NoError(t, err)
		require.NotNil(t, row)
		assert.Equal(t, storage.ControlRequestFailed, row.Status)
		assert.Equal(t, "remote cutover rejected", row.ErrorMessage)
		assert.Equal(t, storage.ForwardingControlRequestCaller, row.RequestedBy)
		assert.True(t, row.IsMirroredRemoteRejection(), "a mirror-created row carries the mirrored-rejection marker")
		assert.NotNil(t, row.CompletedAt)

		pending, err := store.ControlRequests().GetPending(ctx, applyID, storage.ControlOperationCutover)
		require.NoError(t, err)
		assert.Nil(t, pending, "a mirrored rejection is settled, never pending")
	})

	// RecordRemoteFailure_IgnoresPendingRow verifies a rejection report never
	// overwrites a pending row: a pending request is a live command this
	// plane has not handed over yet, so the report in hand describes a
	// superseded attempt and overwriting it would drop the operator's
	// command.
	t.Run("RecordRemoteFailure_IgnoresPendingRow", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)

		applyID := createControlRequestApply(t, store, "control_mirror_pending_db", "apply_control_mirror_pending")
		created, _, err := store.ControlRequests().RequestPending(ctx, &storage.ApplyControlRequest{
			ApplyID:     applyID,
			Operation:   storage.ControlOperationStart,
			Status:      storage.ControlRequestPending,
			RequestedBy: "operator-a",
			Metadata:    []byte(`{}`),
		})
		require.NoError(t, err)

		changed, err := store.ControlRequests().RecordRemoteFailure(ctx, &storage.ApplyControlRequest{
			ApplyID:      applyID,
			Operation:    storage.ControlOperationStart,
			RequestedBy:  storage.ForwardingControlRequestCaller,
			ErrorMessage: "remote start rejected",
		})
		require.NoError(t, err)
		assert.False(t, changed, "a rejection of a superseded attempt must not touch the live request")

		pending, err := store.ControlRequests().GetPending(ctx, applyID, storage.ControlOperationStart)
		require.NoError(t, err)
		require.NotNil(t, pending, "the pending request must survive the stale rejection")
		assert.Equal(t, created.ID, pending.ID)
		assert.Equal(t, "operator-a", pending.RequestedBy)
		assert.Empty(t, pending.ErrorMessage)
	})

	// RecordRemoteFailure_OvertakesCompletedRow verifies a rejection lands on
	// the row a real rejection targets: this plane completes a request the
	// moment the serving plane accepts it, so a later rejection report flips
	// the completed row to failed. The requester who issued the command is
	// preserved over the forwarding path's identity, since the notice exists
	// to tell an operator which of their commands did not take effect.
	t.Run("RecordRemoteFailure_OvertakesCompletedRow", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)

		applyID := createControlRequestApply(t, store, "control_mirror_completed_db", "apply_control_mirror_completed")
		_, _, err := store.ControlRequests().RequestPending(ctx, &storage.ApplyControlRequest{
			ApplyID:     applyID,
			Operation:   storage.ControlOperationStart,
			Status:      storage.ControlRequestPending,
			RequestedBy: "operator-a",
			Metadata:    []byte(`{}`),
		})
		require.NoError(t, err)
		require.NoError(t, store.ControlRequests().CompletePending(ctx, applyID, storage.ControlOperationStart))

		changed, err := store.ControlRequests().RecordRemoteFailure(ctx, &storage.ApplyControlRequest{
			ApplyID:      applyID,
			Operation:    storage.ControlOperationStart,
			RequestedBy:  storage.ForwardingControlRequestCaller,
			ErrorMessage: "remote start rejected",
		})
		require.NoError(t, err)
		assert.True(t, changed)

		row, err := store.ControlRequests().GetByOperation(ctx, applyID, storage.ControlOperationStart)
		require.NoError(t, err)
		require.NotNil(t, row)
		assert.Equal(t, storage.ControlRequestFailed, row.Status)
		assert.Equal(t, "remote start rejected", row.ErrorMessage)
		assert.Equal(t, "operator-a", row.RequestedBy, "the operator who issued the command is preserved over the forwarding path")
	})

	// RecordRemoteFailure_UnchangedReportIsIdempotent verifies the same
	// rejection reported on every poll is recorded exactly once: an unchanged
	// row means the failure is already known, while a report carrying a
	// different error is a distinct rejection and is re-recorded.
	t.Run("RecordRemoteFailure_UnchangedReportIsIdempotent", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)

		applyID := createControlRequestApply(t, store, "control_mirror_idempotent_db", "apply_control_mirror_idempotent")
		report := &storage.ApplyControlRequest{
			ApplyID:      applyID,
			Operation:    storage.ControlOperationCutover,
			RequestedBy:  storage.ForwardingControlRequestCaller,
			ErrorMessage: "remote cutover rejected",
		}
		changed, err := store.ControlRequests().RecordRemoteFailure(ctx, report)
		require.NoError(t, err)
		require.True(t, changed)

		changed, err = store.ControlRequests().RecordRemoteFailure(ctx, report)
		require.NoError(t, err)
		assert.False(t, changed, "an already-recorded rejection must not report changed again")

		changed, err = store.ControlRequests().RecordRemoteFailure(ctx, &storage.ApplyControlRequest{
			ApplyID:      applyID,
			Operation:    storage.ControlOperationCutover,
			RequestedBy:  storage.ForwardingControlRequestCaller,
			ErrorMessage: "remote cutover rejected for a new reason",
		})
		require.NoError(t, err)
		assert.True(t, changed, "a rejection with a different error is a distinct failure")

		row, err := store.ControlRequests().GetByOperation(ctx, applyID, storage.ControlOperationCutover)
		require.NoError(t, err)
		require.NotNil(t, row)
		assert.Equal(t, "remote cutover rejected for a new reason", row.ErrorMessage)
	})

	// A rejection too long for the column is stored cut to fit, and the same
	// report on the next poll still matches the row that recorded it, so it is
	// recorded once rather than rewritten on every poll.
	t.Run("RecordRemoteFailure_OverLongReportIsCutAndIdempotent", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)

		applyID := createControlRequestApply(t, store, "control_mirror_long_db", "apply_control_mirror_long")
		report := &storage.ApplyControlRequest{
			ApplyID:      applyID,
			Operation:    storage.ControlOperationCutover,
			RequestedBy:  storage.ForwardingControlRequestCaller,
			ErrorMessage: overLongFailureMessage,
		}
		changed, err := store.ControlRequests().RecordRemoteFailure(ctx, report)
		require.NoError(t, err, "a remote rejection with a long reason is stored")
		require.True(t, changed)
		row, err := store.ControlRequests().GetByOperation(ctx, applyID, storage.ControlOperationCutover)
		require.NoError(t, err)
		require.NotNil(t, row)
		assert.Equal(t, storage.ControlRequestFailed, row.Status)
		assertStoredMessage(t, overLongFailureMessageStored, row.ErrorMessage, "the rejection is cut")
		assert.True(t, report.ErrorMessage == overLongFailureMessage, "the caller's report is left as it was given")

		changed, err = store.ControlRequests().RecordRemoteFailure(ctx, report)
		require.NoError(t, err)
		assert.False(t, changed, "the same long rejection reported again is already recorded")

		changed, err = store.ControlRequests().RecordRemoteFailure(ctx, &storage.ApplyControlRequest{
			ApplyID:      applyID,
			Operation:    storage.ControlOperationCutover,
			RequestedBy:  storage.ForwardingControlRequestCaller,
			ErrorMessage: overLongFailureMessage + " and more",
		})
		require.NoError(t, err)
		assert.False(t, changed, "a report that differs only past the column's width stores the same message, so nothing changes")

		changed, err = store.ControlRequests().RecordRemoteFailure(ctx, &storage.ApplyControlRequest{
			ApplyID:      applyID,
			Operation:    storage.ControlOperationCutover,
			RequestedBy:  storage.ForwardingControlRequestCaller,
			ErrorMessage: "y" + overLongFailureMessage[1:],
		})
		require.NoError(t, err)
		assert.True(t, changed, "a long rejection that differs within the column's width is a distinct failure")
	})

	// ClearRemoteFailure_ClearsMirroredRejection verifies the mirror retires
	// its own rejection once the operation later succeeds: the mirror-created
	// failed row settles as completed with its error cleared, and a second
	// clear reports nothing left to do.
	t.Run("ClearRemoteFailure_ClearsMirroredRejection", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)

		applyID := createControlRequestApply(t, store, "control_mirror_clear_db", "apply_control_mirror_clear")
		changed, err := store.ControlRequests().RecordRemoteFailure(ctx, &storage.ApplyControlRequest{
			ApplyID:      applyID,
			Operation:    storage.ControlOperationCutover,
			RequestedBy:  storage.ForwardingControlRequestCaller,
			ErrorMessage: "remote cutover rejected",
		})
		require.NoError(t, err)
		require.True(t, changed)

		cleared, err := store.ControlRequests().ClearRemoteFailure(ctx, applyID, storage.ControlOperationCutover)
		require.NoError(t, err)
		assert.True(t, cleared)

		row, err := store.ControlRequests().GetByOperation(ctx, applyID, storage.ControlOperationCutover)
		require.NoError(t, err)
		require.NotNil(t, row)
		assert.Equal(t, storage.ControlRequestCompleted, row.Status)
		assert.Empty(t, row.ErrorMessage)

		cleared, err = store.ControlRequests().ClearRemoteFailure(ctx, applyID, storage.ControlOperationCutover)
		require.NoError(t, err)
		assert.False(t, cleared, "an already-cleared rejection has nothing left to clear")
	})

	// ClearRemoteFailure_IgnoresRowsItDidNotCreate verifies only a row the
	// mirror itself created is the mirror's to clear: a missing row, a
	// pending request, and a failure this plane recorded through its own
	// request lifecycle are all left untouched, since clearing them could
	// erase a failure recorded for this plane's own reason.
	t.Run("ClearRemoteFailure_IgnoresRowsItDidNotCreate", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)

		applyID := createControlRequestApply(t, store, "control_mirror_ignore_db", "apply_control_mirror_ignore")

		cleared, err := store.ControlRequests().ClearRemoteFailure(ctx, applyID, storage.ControlOperationStart)
		require.NoError(t, err)
		assert.False(t, cleared, "a missing row has nothing to clear")

		_, _, err = store.ControlRequests().RequestPending(ctx, &storage.ApplyControlRequest{
			ApplyID:     applyID,
			Operation:   storage.ControlOperationStart,
			Status:      storage.ControlRequestPending,
			RequestedBy: "operator-a",
			Metadata:    []byte(`{}`),
		})
		require.NoError(t, err)

		cleared, err = store.ControlRequests().ClearRemoteFailure(ctx, applyID, storage.ControlOperationStart)
		require.NoError(t, err)
		assert.False(t, cleared, "a pending request is not the mirror's to clear")

		pending, err := store.ControlRequests().GetPending(ctx, applyID, storage.ControlOperationStart)
		require.NoError(t, err)
		require.NotNil(t, pending)

		require.NoError(t, store.ControlRequests().FailPending(ctx, applyID, storage.ControlOperationStart, "local start failed"))

		cleared, err = store.ControlRequests().ClearRemoteFailure(ctx, applyID, storage.ControlOperationStart)
		require.NoError(t, err)
		assert.False(t, cleared, "a locally recorded failure is not the mirror's to clear")

		row, err := store.ControlRequests().GetByOperation(ctx, applyID, storage.ControlOperationStart)
		require.NoError(t, err)
		require.NotNil(t, row)
		assert.Equal(t, storage.ControlRequestFailed, row.Status)
		assert.Equal(t, "local start failed", row.ErrorMessage)
	})

	t.Run("RequestPending_DBError", func(t *testing.T) {
		store := h.NewUnreachableStorage(t)
		_, _, err := store.ControlRequests().RequestPending(t.Context(), &storage.ApplyControlRequest{
			ApplyID:   1,
			Operation: storage.ControlOperationStart,
			Status:    storage.ControlRequestPending,
			Metadata:  []byte(`{}`),
		})
		require.Error(t, err)
	})

	t.Run("GetPending_DBError", func(t *testing.T) {
		store := h.NewUnreachableStorage(t)
		_, err := store.ControlRequests().GetPending(t.Context(), 1, storage.ControlOperationStart)
		require.Error(t, err)
	})

	t.Run("GetByOperation_DBError", func(t *testing.T) {
		store := h.NewUnreachableStorage(t)
		_, err := store.ControlRequests().GetByOperation(t.Context(), 1, storage.ControlOperationStart)
		require.Error(t, err)
	})

	t.Run("CompletePending_DBError", func(t *testing.T) {
		store := h.NewUnreachableStorage(t)
		require.Error(t, store.ControlRequests().CompletePending(t.Context(), 1, storage.ControlOperationStart))
	})

	t.Run("FailPending_DBError", func(t *testing.T) {
		store := h.NewUnreachableStorage(t)
		require.Error(t, store.ControlRequests().FailPending(t.Context(), 1, storage.ControlOperationStart, "failure"))
	})

	t.Run("ListPending_DBError", func(t *testing.T) {
		store := h.NewUnreachableStorage(t)
		_, err := store.ControlRequests().ListPending(t.Context(), 1)
		require.Error(t, err)
	})

	t.Run("ListSettled_DBError", func(t *testing.T) {
		store := h.NewUnreachableStorage(t)
		_, err := store.ControlRequests().ListSettled(t.Context(), 1)
		require.Error(t, err)
	})

	t.Run("ListByApply_DBError", func(t *testing.T) {
		store := h.NewUnreachableStorage(t)
		_, err := store.ControlRequests().ListByApply(t.Context(), 1)
		require.Error(t, err)
	})

	t.Run("RecordRemoteFailure_DBError", func(t *testing.T) {
		store := h.NewUnreachableStorage(t)
		_, err := store.ControlRequests().RecordRemoteFailure(t.Context(), &storage.ApplyControlRequest{
			ApplyID:      1,
			Operation:    storage.ControlOperationStart,
			ErrorMessage: "failure",
		})
		require.Error(t, err)
	})

	t.Run("ClearRemoteFailure_DBError", func(t *testing.T) {
		store := h.NewUnreachableStorage(t)
		_, err := store.ControlRequests().ClearRemoteFailure(t.Context(), 1, storage.ControlOperationStart)
		require.Error(t, err)
	})

	t.Run("StopQueuedStart_DBError", func(t *testing.T) {
		store := h.NewUnreachableStorage(t)
		_, _, err := store.ControlRequests().StopQueuedStart(t.Context(), &storage.ApplyControlRequest{
			ApplyID: 1, Operation: storage.ControlOperationStop, Status: storage.ControlRequestPending,
		}, true)
		require.Error(t, err)
	})

	t.Run("ListStrandedPending_DBError", func(t *testing.T) {
		store := h.NewUnreachableStorage(t)
		_, err := store.ControlRequests().ListStrandedPending(t.Context(), 1)
		require.Error(t, err)
	})

	t.Run("ListStrandedPending_RejectsNonPositiveLimit", func(t *testing.T) {
		store := h.NewStorage(t)
		_, err := store.ControlRequests().ListStrandedPending(t.Context(), 0)
		require.ErrorContains(t, err, "limit must be positive")
	})
}
