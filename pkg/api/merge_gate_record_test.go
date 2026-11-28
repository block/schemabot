package api

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

// drivenApply is the drive's own copy of the apply under test.
var drivenApply = &storage.Apply{ID: 7, ApplyIdentifier: "apply-gate-test", Database: "gate_db", DatabaseType: "mysql", Environment: "staging"}

type staticGetApplyStore struct {
	storage.ApplyStore
	apply *storage.Apply
	err   error
	gets  int
}

func (s *staticGetApplyStore) Get(context.Context, int64) (*storage.Apply, error) {
	s.gets++
	if s.err != nil {
		return nil, s.err
	}
	return s.apply, nil
}

// capturingMergeGateStore captures every Record call. duplicate makes Record
// report the request as already recorded; err makes it fail.
type capturingMergeGateStore struct {
	storage.MergeGateRequestStore
	recorded  []*storage.MergeGateRequest
	duplicate bool
	err       error
}

func (s *capturingMergeGateStore) Record(_ context.Context, req *storage.MergeGateRequest) (bool, error) {
	s.recorded = append(s.recorded, req)
	if s.err != nil {
		return false, s.err
	}
	return !s.duplicate, nil
}

type mockStorageWithMergeGate struct {
	mockStorage
	applies   storage.ApplyStore
	mergeGate storage.MergeGateRequestStore
}

func (m *mockStorageWithMergeGate) Applies() storage.ApplyStore { return m.applies }
func (m *mockStorageWithMergeGate) MergeGateRequests() storage.MergeGateRequestStore {
	return m.mergeGate
}

// TestRecordMergeGateGatedOnConsumer verifies the drive tail records a
// merge gate request only when a merge gate consumer is registered. A server
// with no GitHub runtime — a gRPC/CLI-only deployment — has no PR check state
// to refresh and no processor to drain requests, so a recorded row would sit
// pending forever; the drive tail must skip recording entirely there. With a
// consumer registered, the request is recorded with the apply's target and
// attribution and the consumer is woken.
func TestRecordMergeGateGatedOnConsumer(t *testing.T) {
	newService := func() (*Service, *capturingMergeGateStore) {
		svc, gateStore, _ := newMergeGateRecordService(state.Apply.Completed)
		return svc, gateStore
	}

	t.Run("no consumer registered skips recording", func(t *testing.T) {
		svc, gateStore := newService()

		svc.recordMergeGateIfApplyResolved(t.Context(), 0, drivenApply, state.Apply.Completed)

		assert.Empty(t, gateStore.recorded,
			"a server without a merge gate consumer must not record requests nothing will drain")
	})

	t.Run("registered consumer records and is woken", func(t *testing.T) {
		svc, gateStore := newService()
		woken := 0
		svc.OnMergeGateRecorded = func() { woken++ }

		svc.recordMergeGateIfApplyResolved(t.Context(), 0, drivenApply, state.Apply.Completed)

		require.Len(t, gateStore.recorded, 1)
		recorded := gateStore.recorded[0]
		assert.Equal(t, "apply-gate-test", recorded.ApplyIdentifier)
		assert.Equal(t, "gate_db", recorded.DatabaseName)
		assert.Equal(t, "mysql", recorded.DatabaseType)
		assert.Equal(t, "staging", recorded.Environment)
		assert.Equal(t, "octocat/hello-world", recorded.Repository)
		assert.Equal(t, "1", recorded.ChangeKey)
		assert.Equal(t, "cli:tester@host", recorded.RequestedBy)
		assert.Equal(t, 1, woken, "the drive tail wakes the consumer exactly once per recording")
	})
}

// newMergeGateRecordService builds a Service whose apply store returns one
// apply in storedState and whose merge gate store captures Record calls.
func newMergeGateRecordService(storedState string) (*Service, *capturingMergeGateStore, *staticGetApplyStore) {
	gateStore := &capturingMergeGateStore{}
	applies := &staticGetApplyStore{apply: &storage.Apply{
		ID:              7,
		ApplyIdentifier: "apply-gate-test",
		Database:        "gate_db",
		DatabaseType:    "mysql",
		Environment:     "staging",
		Repository:      "octocat/hello-world",
		PullRequest:     1,
		Caller:          "cli:tester@host",
		State:           storedState,
	}}
	st := &mockStorageWithMergeGate{applies: applies, mergeGate: gateStore}
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	return New(st, testServerConfig(), nil, logger), gateStore, applies
}

// TestRecordMergeGateOnlyOnTerminalSuccess verifies that only an apply whose
// stored state is completed records a merge gate request. A failed or stopped
// apply can still reopen or resume and reach more cutovers, and requests are
// unique per apply, so recording at one of those outcomes would fan out too
// early and never again. A pass that derived failed or cancelled reloads the
// apply only to name it in the log that sibling PRs are not re-planned; any
// other pass that did not derive completed returns before reading storage.
func TestRecordMergeGateOnlyOnTerminalSuccess(t *testing.T) {
	for _, derived := range []string{state.Apply.Failed, state.Apply.Cancelled} {
		t.Run("derived "+derived+" records nothing and reloads the apply only for the log", func(t *testing.T) {
			svc, gateStore, applies := newMergeGateRecordService(derived)
			svc.OnMergeGateRecorded = func() { t.Error("consumer woken for an apply that ended without completing") }

			svc.recordMergeGateIfApplyResolved(t.Context(), 0, drivenApply, derived)

			assert.Empty(t, gateStore.recorded)
			assert.Equal(t, 1, applies.gets, "the apply is reloaded once to name it in the log")
		})
	}
	for _, derived := range []string{state.Apply.Running, state.Apply.Stopped, state.Apply.Reverted} {
		t.Run("derived "+derived+" records nothing and reads nothing", func(t *testing.T) {
			svc, gateStore, applies := newMergeGateRecordService(state.Apply.Completed)
			svc.OnMergeGateRecorded = func() { t.Error("consumer woken for a pass that did not derive completed") }

			svc.recordMergeGateIfApplyResolved(t.Context(), 0, drivenApply, derived)

			assert.Empty(t, gateStore.recorded)
			assert.Zero(t, applies.gets, "a pass that did not derive completed must not reload the apply")
		})
	}
	for _, stored := range []string{state.Apply.Running, state.Apply.Failed, state.Apply.Stopped, state.Apply.Cancelled, state.Apply.Reverted} {
		t.Run("stored "+stored+" after a completed derivation records nothing", func(t *testing.T) {
			svc, gateStore, applies := newMergeGateRecordService(stored)
			svc.OnMergeGateRecorded = func() { t.Error("consumer woken for an apply that is not stored as completed") }

			svc.recordMergeGateIfApplyResolved(t.Context(), 0, drivenApply, state.Apply.Completed)

			assert.Empty(t, gateStore.recorded, "the stored state, not the derivation, decides")
			assert.Equal(t, 1, applies.gets)
		})
	}
}

// TestRecordMergeGateWakesOnlyOnNewRecording verifies the consumer is woken
// only when this call wrote the request. A request another driver already
// recorded was already announced, and a failed write recorded nothing.
func TestRecordMergeGateWakesOnlyOnNewRecording(t *testing.T) {
	t.Run("already recorded", func(t *testing.T) {
		svc, gateStore, _ := newMergeGateRecordService(state.Apply.Completed)
		gateStore.duplicate = true
		svc.OnMergeGateRecorded = func() { t.Error("consumer woken for a request another driver recorded") }

		svc.recordMergeGateIfApplyResolved(t.Context(), 0, drivenApply, state.Apply.Completed)

		assert.Len(t, gateStore.recorded, 1)
	})

	t.Run("record fails", func(t *testing.T) {
		svc, gateStore, _ := newMergeGateRecordService(state.Apply.Completed)
		gateStore.err = errors.New("storage unavailable")
		svc.OnMergeGateRecorded = func() { t.Error("consumer woken although nothing was recorded") }

		svc.recordMergeGateIfApplyResolved(t.Context(), 0, drivenApply, state.Apply.Completed)

		assert.Len(t, gateStore.recorded, 1)
	})
}

type recoverTestStorageWithMergeGate struct {
	recoverTestStorage
	mergeGate storage.MergeGateRequestStore
}

func (s *recoverTestStorageWithMergeGate) MergeGateRequests() storage.MergeGateRequestStore {
	return s.mergeGate
}

// An apply whose last operation completed but whose drive stopped before it
// stored the parent outcome is settled later by the operation-projection
// repair. That repair is the only place the apply reaches terminal success, so
// it records the merge gate request a drive tail would have, and sibling PRs
// planned against the old schema are re-planned without waiting for the
// backstop sweep. A repair that settles the apply any other way records nothing.
func TestRecoverApplyOperationProjection_RecordsMergeGateOnTerminalSuccess(t *testing.T) {
	tests := []struct {
		name       string
		opState    string
		wantRecord bool
	}{
		{name: "a completed operation records the merge gate request", opState: state.ApplyOperation.Completed, wantRecord: true},
		{name: "a cancelled operation records nothing", opState: state.ApplyOperation.Cancelled},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			applyStore := &projectionRepairApplyStore{casApplyStore: casApplyStore{
				template: storage.Apply{
					ID: 7, ApplyIdentifier: "apply-stranded", Database: "testdb",
					DatabaseType: storage.DatabaseTypeMySQL, Environment: "staging", Deployment: "west",
					Repository: "octocat/hello-world", PullRequest: 3,
				},
				state: state.Apply.Running,
			}}
			gateStore := &capturingMergeGateStore{}
			st := &recoverTestStorageWithMergeGate{
				recoverTestStorage: recoverTestStorage{
					applies: applyStore,
					ops:     &recoverOperationStore{op: &storage.ApplyOperation{ID: 42, ApplyID: 7, Deployment: "west", State: tt.opState}},
					control: &fakeControlRequestStore{},
					tasks:   &stubTaskStore{},
				},
				mergeGate: gateStore,
			}
			svc := New(st, testServerConfig(), nil, slog.New(slog.DiscardHandler))
			woken := 0
			svc.OnMergeGateRecorded = func() { woken++ }

			require.Equal(t, claimSettled, svc.recoverApplyOperationProjection(t.Context(), 1, "driver-1"))

			if !tt.wantRecord {
				assert.Empty(t, gateStore.recorded, "only terminal success changes the target schema")
				assert.Zero(t, woken)
				return
			}
			require.Len(t, gateStore.recorded, 1)
			assert.Equal(t, "apply-stranded", gateStore.recorded[0].ApplyIdentifier)
			assert.Equal(t, "testdb", gateStore.recorded[0].DatabaseName)
			assert.Equal(t, "staging", gateStore.recorded[0].Environment)
			assert.Equal(t, "octocat/hello-world", gateStore.recorded[0].Repository)
			assert.Equal(t, "3", gateStore.recorded[0].ChangeKey)
			assert.Equal(t, 1, woken)
		})
	}
}

// TestRecordMergeGateCountsReloadFailure verifies that a completed apply whose
// reload fails counts as a lost recording, the same as a failed insert. The
// backstop sweep recovers both, and the counter is how an operator sees that
// drive tails are losing recordings.
func TestRecordMergeGateCountsReloadFailure(t *testing.T) {
	reader := installManualMetricReader(t)
	svc, gateStore, applies := newMergeGateRecordService(state.Apply.Completed)
	svc.OnMergeGateRecorded = func() { t.Error("consumer woken although nothing was recorded") }
	applies.err = errors.New("storage unavailable")

	svc.recordMergeGateIfApplyResolved(t.Context(), 0, drivenApply, state.Apply.Completed)

	assert.Empty(t, gateStore.recorded, "no request is recorded without the stored apply")
	points := collectCounterPoints(t, reader, "schemabot.merge_gate.record_failures_total")
	require.Len(t, points, 1)
	assert.Equal(t, int64(1), points[0].Value)
	database, ok := points[0].Attributes.Value("database")
	require.True(t, ok)
	assert.Equal(t, "gate_db", database.AsString())
}
