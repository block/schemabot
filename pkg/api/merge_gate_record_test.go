package api

import (
	"context"
	"log/slog"
	"os"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

type staticGetApplyStore struct {
	storage.ApplyStore
	apply *storage.Apply
}

func (s *staticGetApplyStore) Get(context.Context, int64) (*storage.Apply, error) {
	return s.apply, nil
}

type capturingMergeGateStore struct {
	storage.MergeGateRequestStore
	recorded []*storage.MergeGateRequest
}

func (s *capturingMergeGateStore) Record(_ context.Context, req *storage.MergeGateRequest) (bool, error) {
	s.recorded = append(s.recorded, req)
	return true, nil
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
		gateStore := &capturingMergeGateStore{}
		st := &mockStorageWithMergeGate{
			applies: &staticGetApplyStore{apply: &storage.Apply{
				ID:              7,
				ApplyIdentifier: "apply-gate-test",
				Database:        "gate_db",
				DatabaseType:    "mysql",
				Environment:     "staging",
				Repository:      "octocat/hello-world",
				PullRequest:     1,
				Caller:          "cli:tester@host",
				State:           state.Apply.Completed,
			}},
			mergeGate: gateStore,
		}
		logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
		return New(st, testServerConfig(), nil, logger), gateStore
	}

	t.Run("no consumer registered skips recording", func(t *testing.T) {
		svc, gateStore := newService()

		svc.recordMergeGateIfApplyResolved(t.Context(), 0, 7)

		assert.Empty(t, gateStore.recorded,
			"a server without a merge gate consumer must not record requests nothing will drain")
	})

	t.Run("registered consumer records and is woken", func(t *testing.T) {
		svc, gateStore := newService()
		woken := 0
		svc.OnMergeGateRecorded = func() { woken++ }

		svc.recordMergeGateIfApplyResolved(t.Context(), 0, 7)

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
