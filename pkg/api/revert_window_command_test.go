package api

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/apitypes"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

// revertWindowCommandCase is one of the two controls an operator sends while
// an apply is in its revert window, with how a test drives its data plane.
type revertWindowCommandCase struct {
	name      string
	operation storage.ControlOperation
	opposite  storage.ControlOperation
	// stateAfter is the state the apply reaches once the control ran.
	stateAfter string
	send       func(s *Service, ctx context.Context, req apitypes.ControlRequest) (*apitypes.ControlResponse, error)
	// answer sets how the data plane answers the immediate attempt.
	answer func(m *mockTernClient, accepted bool, errorMessage string, err error)
	// called reports whether the data plane received the control, and
	// forget clears that record.
	called func(m *mockTernClient) bool
	forget func(m *mockTernClient)
}

var revertWindowCommandCases = []revertWindowCommandCase{
	{
		name:       "revert",
		operation:  storage.ControlOperationRevert,
		opposite:   storage.ControlOperationSkipRevert,
		stateAfter: state.Apply.Reverted,
		send:       (*Service).ExecuteRevert,
		answer: func(m *mockTernClient, accepted bool, errorMessage string, err error) {
			m.revertResp = &ternv1.RevertResponse{Accepted: accepted, ErrorMessage: errorMessage}
			m.revertErr = err
		},
		called: func(m *mockTernClient) bool { return m.revertReq != nil },
		forget: func(m *mockTernClient) { m.revertReq = nil },
	},
	{
		name:       "skip-revert",
		operation:  storage.ControlOperationSkipRevert,
		opposite:   storage.ControlOperationRevert,
		stateAfter: state.Apply.Completed,
		send:       (*Service).ExecuteSkipRevert,
		answer: func(m *mockTernClient, accepted bool, errorMessage string, err error) {
			m.skipRevertResp = &ternv1.SkipRevertResponse{Accepted: accepted, ErrorMessage: errorMessage}
			m.skipRevertErr = err
		},
		called: func(m *mockTernClient) bool { return m.skipRevertReq != nil },
		forget: func(m *mockTernClient) { m.skipRevertReq = nil },
	},
}

// revertWindowCommandApplyID names the apply the revert-window command tests
// act on.
const revertWindowCommandApplyID = "apply-revert-window-command"

// revertWindowCommandFixture is a service whose one PlanetScale apply is in its
// revert window, with the data plane and control request store a test drives
// and reads.
type revertWindowCommandFixture struct {
	tc      revertWindowCommandCase
	svc     *Service
	apply   *storage.Apply
	tern    *mockTernClient
	control *memoryControlRequestStore
}

func newRevertWindowCommandFixture(t *testing.T, tc revertWindowCommandCase) *revertWindowCommandFixture {
	t.Helper()
	apply := activeTestApply(revertWindowCommandApplyID)
	apply.State = state.Apply.RevertWindow
	apply.Engine = storage.EnginePlanetScale
	apply.DatabaseType = storage.DatabaseTypeVitess
	tern := &mockTernClient{}
	svc, stores := newControlTestServiceWithStores(tern, apply, nil)
	return &revertWindowCommandFixture{tc: tc, svc: svc, apply: apply, tern: tern, control: stores.controls}
}

// send sends the command commandID the way a PR comment does.
func (f *revertWindowCommandFixture) send(t *testing.T, commandID string) (*apitypes.ControlResponse, error) {
	t.Helper()
	return f.tc.send(f.svc, t.Context(), apitypes.ControlRequest{
		ApplyID:     revertWindowCommandApplyID,
		Environment: "staging",
		Caller:      "github:alice@octocat/hello-world#7",
		CommandID:   commandID,
	})
}

// stored returns the apply's stored request for the fixture's control.
func (f *revertWindowCommandFixture) stored(t *testing.T) *storage.ApplyControlRequest {
	t.Helper()
	stored, err := f.control.GetByOperation(t.Context(), f.apply.ID, f.tc.operation)
	require.NoError(t, err)
	require.NotNil(t, stored)
	return stored
}

// A revert or skip-revert that names its operator command, as a redelivered
// PR comment does, runs once per command. A re-send of a command that already
// settled its request answers with that outcome, even after the schema change
// left its revert window, and never sends a control the data plane refused
// again without the operator asking.
func TestRevertWindowControls_RecordEachCommandOnce(t *testing.T) {
	command := storage.NewControlCommandID(1, 1001)
	for _, tc := range revertWindowCommandCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Run("records the request with the command it carries", func(t *testing.T) {
				f := newRevertWindowCommandFixture(t, tc)
				tc.answer(f.tern, true, "", nil)

				resp, err := f.send(t, command)
				require.NoError(t, err)
				assert.True(t, resp.Accepted)
				assert.Empty(t, resp.Status)
				stored := f.stored(t)
				assert.Equal(t, storage.ControlRequestCompleted, stored.Status)
				commandID, err := stored.ControlCommandID()
				require.NoError(t, err)
				assert.Equal(t, command, commandID)
			})

			t.Run("a re-send after it ran answers already handled once the revert window closed", func(t *testing.T) {
				f := newRevertWindowCommandFixture(t, tc)
				tc.answer(f.tern, true, "", nil)
				_, err := f.send(t, command)
				require.NoError(t, err)
				completed := f.stored(t)
				f.apply.State = tc.stateAfter
				tc.forget(f.tern)

				resp, err := f.send(t, command)
				require.NoError(t, err, "a re-send of a settled command is answered, not rejected for the schema change's current state")
				assert.True(t, resp.Accepted)
				assert.Equal(t, apitypes.ControlStatusAlreadyHandled, resp.Status)
				assert.Empty(t, resp.ErrorMessage)
				assert.False(t, tc.called(f.tern), "the data plane is not sent the control again")
				assert.Equal(t, completed.Revision, f.stored(t).Revision, "the re-send records nothing")
			})

			t.Run("a re-send after the data plane refused it names the refusal and does not send it again", func(t *testing.T) {
				f := newRevertWindowCommandFixture(t, tc)
				tc.answer(f.tern, false, "deploy request is closed", nil)
				_, err := f.send(t, command)
				require.NoError(t, err)
				failed := f.stored(t)
				require.Equal(t, storage.ControlRequestFailed, failed.Status)
				tc.forget(f.tern)

				resp, err := f.send(t, command)
				require.NoError(t, err)
				assert.False(t, resp.Accepted, "a re-send of a refused control reads as the refusal, not as a control that will run")
				assert.Equal(t, apitypes.ControlStatusAlreadyHandled, resp.Status)
				assert.Equal(t, failed.ErrorMessage, resp.ErrorMessage)
				assert.False(t, tc.called(f.tern), "the refused control is not sent again")
				stored := f.stored(t)
				assert.Equal(t, storage.ControlRequestFailed, stored.Status, "the refused request stays failed")
				assert.Equal(t, failed.Revision, stored.Revision)

				tc.answer(f.tern, true, "", nil)
				retried, err := f.send(t, storage.NewControlCommandID(1, 1002))
				require.NoError(t, err)
				assert.True(t, retried.Accepted)
				assert.Empty(t, retried.Status, "a new command sends the control again")
				assert.True(t, tc.called(f.tern))
				assert.Equal(t, storage.ControlRequestCompleted, f.stored(t).Status)
			})

			t.Run("a delayed re-send of an earlier command answers with the newer command's outcome", func(t *testing.T) {
				f := newRevertWindowCommandFixture(t, tc)
				tc.answer(f.tern, false, "deploy request is closed", nil)
				_, err := f.send(t, command)
				require.NoError(t, err)
				tc.forget(f.tern)

				resp, err := f.send(t, storage.NewControlCommandID(1, 1000))
				require.NoError(t, err)
				assert.Equal(t, apitypes.ControlStatusAlreadyHandled, resp.Status)
				assert.False(t, tc.called(f.tern))
				assert.Equal(t, storage.ControlRequestFailed, f.stored(t).Status)
			})

			t.Run("a re-send while its request is pending is answered before the revert window check", func(t *testing.T) {
				f := newRevertWindowCommandFixture(t, tc)
				tc.answer(f.tern, false, "", errors.New("data plane unavailable"))
				_, err := f.send(t, command)
				require.NoError(t, err)
				pending := f.stored(t)
				require.Equal(t, storage.ControlRequestPending, pending.Status, "a failed immediate attempt leaves the request for the apply owner")
				f.apply.State = state.Apply.Reverting
				tc.forget(f.tern)
				wake := listenForOperatorWake(f.svc)

				resp, err := f.send(t, command)
				require.NoError(t, err, "the command's own request is pending, so the re-send is not refused for the state it moved the schema change to")
				assert.True(t, resp.Accepted)
				assert.Equal(t, apitypes.ControlStatusAlreadyRequested, resp.Status)
				assert.False(t, tc.called(f.tern))
				assert.Equal(t, pending.Revision, f.stored(t).Revision, "the re-send records nothing")
				select {
				case <-wake:
				default:
					assert.Fail(t, "the re-send wakes the operator, so a request left by a pod that died is driven now rather than on the next poll")
				}
			})

			t.Run("a re-send while its request is pending is answered before a contradicting control", func(t *testing.T) {
				f := newRevertWindowCommandFixture(t, tc)
				tc.answer(f.tern, false, "", errors.New("data plane unavailable"))
				_, err := f.send(t, command)
				require.NoError(t, err)
				_, _, err = f.control.RequestPending(t.Context(), &storage.ApplyControlRequest{
					ApplyID:     f.apply.ID,
					Operation:   tc.opposite,
					Status:      storage.ControlRequestPending,
					RequestedBy: "cli:bob",
				})
				require.NoError(t, err)

				resp, err := f.send(t, command)
				require.NoError(t, err, "the contradicting control arrived after this command recorded its own, so the re-send is not refused for it")
				assert.Equal(t, apitypes.ControlStatusAlreadyRequested, resp.Status)
			})
		})
	}
}

// staleRevertWindowReadControlStore answers the first staleReads reads of an
// apply's request for operation as if none existed, the way a read taken
// before another pod's write does. Writes, and reads of other operations, see
// the real row.
type staleRevertWindowReadControlStore struct {
	*memoryControlRequestStore
	operation  storage.ControlOperation
	staleReads int
}

func (s *staleRevertWindowReadControlStore) GetByOperation(ctx context.Context, applyID int64, op storage.ControlOperation) (*storage.ApplyControlRequest, error) {
	if op == s.operation && s.staleReads > 0 {
		s.staleReads--
		return nil, nil
	}
	return s.memoryControlRequestStore.GetByOperation(ctx, applyID, op)
}

// A revert-window command can settle on another pod while a re-send of it is
// being handled. The write then finds the row the command settled and answers
// with its outcome: the refused control is not recorded again.
func TestRevertWindowControls_CommandSettlingDuringAReSendIsAnswered(t *testing.T) {
	command := storage.NewControlCommandID(1, 1001)
	for _, tc := range revertWindowCommandCases {
		t.Run(tc.name, func(t *testing.T) {
			f := newRevertWindowCommandFixture(t, tc)
			tc.answer(f.tern, false, "deploy request is closed", nil)
			_, err := f.send(t, command)
			require.NoError(t, err)
			failed := f.stored(t)
			require.Equal(t, storage.ControlRequestFailed, failed.Status)
			stale := &staleRevertWindowReadControlStore{memoryControlRequestStore: f.control, operation: tc.operation, staleReads: 1}
			f.svc.storage.(*mockStorageWithApplyStores).controls = stale
			tc.forget(f.tern)

			resp, err := f.send(t, command)
			require.NoError(t, err)
			assert.False(t, resp.Accepted)
			assert.Equal(t, apitypes.ControlStatusAlreadyHandled, resp.Status)
			assert.Equal(t, failed.ErrorMessage, resp.ErrorMessage)
			assert.False(t, tc.called(f.tern), "the refused control is not sent again")
			stored := f.stored(t)
			assert.Equal(t, storage.ControlRequestFailed, stored.Status, "the refused request is not re-armed")
			assert.Equal(t, failed.Revision, stored.Revision)
		})
	}
}

// A revert-window control that names no command, as the HTTP route sends, is
// recorded as a new command on every send: a refused control is sent again by
// the next one.
func TestRevertWindowControls_RequestWithoutCommandSendsARefusedControlAgain(t *testing.T) {
	for _, tc := range revertWindowCommandCases {
		t.Run(tc.name, func(t *testing.T) {
			f := newRevertWindowCommandFixture(t, tc)
			tc.answer(f.tern, false, "deploy request is closed", nil)
			_, err := f.send(t, "")
			require.NoError(t, err)
			failed := f.stored(t)
			require.Equal(t, storage.ControlRequestFailed, failed.Status)
			tc.forget(f.tern)
			tc.answer(f.tern, true, "", nil)

			resp, err := f.send(t, "")
			require.NoError(t, err)
			assert.True(t, resp.Accepted)
			assert.Empty(t, resp.Status)
			assert.True(t, tc.called(f.tern), "a send with no command is a new request")
			stored := f.stored(t)
			assert.Equal(t, storage.ControlRequestCompleted, stored.Status)
			assert.Greater(t, stored.Revision, failed.Revision)
		})
	}
}
