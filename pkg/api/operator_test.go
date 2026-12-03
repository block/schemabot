package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"os"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/panicsafe"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/tern"
)

func TestDriversConfig(t *testing.T) {
	t.Run("default drivers", func(t *testing.T) {
		config := &ServerConfig{}
		assert.Equal(t, 0, config.Drivers)
		assert.Equal(t, 4, DefaultDrivers)
	})

	t.Run("configured drivers", func(t *testing.T) {
		config := &ServerConfig{Drivers: 3}
		assert.Equal(t, 3, config.Drivers)
	})
}

// recordingApplyOperationStore records the state-mutating call made by
// markOperationFromApplyState. It embeds the interface so only the methods the
// test exercises need implementations; any other call panics, which keeps the
// test honest about the code path it covers.
type recordingApplyOperationStore struct {
	stubApplyOperationStore
	updateStateID    int64
	updateStateValue string
	updateStateErr   error
}

func (r *recordingApplyOperationStore) UpdateState(_ context.Context, id int64, newState string) error {
	r.updateStateID = id
	r.updateStateValue = newState
	return r.updateStateErr
}

type mockStorageWithApplyOperations struct {
	mockStorage
	applyOps storage.ApplyOperationStore
}

func (m *mockStorageWithApplyOperations) ApplyOperations() storage.ApplyOperationStore {
	return m.applyOps
}

func newOperatorTestService(opStore storage.ApplyOperationStore) *Service {
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	return New(&mockStorageWithApplyOperations{applyOps: opStore}, testServerConfig(), nil, logger)
}

// failingStopReconciliationApplyStore errors on the stop-reconciliation claim.
// It embeds the interface so only that method needs an implementation; any
// other call panics, which keeps the test honest about the code path it covers.
type failingStopReconciliationApplyStore struct {
	storage.ApplyStore
	err error
}

func (s *failingStopReconciliationApplyStore) FindNextApplyForStopReconciliation(context.Context, string) (*storage.Apply, error) {
	return nil, s.err
}

// TestRecoverApplyPendingStop_ClaimErrorDoesNotConsumeTick verifies the driver
// ladder keeps moving when the stop-reconciliation claim itself fails: a failed
// claim did no work and holds no lease, so the tick must fall through to the
// operation claim instead of a persistent storage error on this first rung
// starving every claim the driver runs after it.
func TestRecoverApplyPendingStop_ClaimErrorDoesNotConsumeTick(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	svc := New(&mockStorageWithApplyStores{
		applies: &failingStopReconciliationApplyStore{err: errors.New("storage unavailable")},
	}, testServerConfig(), nil, logger)

	consumed := svc.recoverApplyPendingStop(t.Context(), 1, driverLeaseOwner(1))

	assert.Equal(t, claimFellThrough, consumed, "a failed stop-reconciliation claim must not consume the driver tick")
}

type noopProgressObserver struct{}

func (noopProgressObserver) OnProgress(*storage.Apply, []*storage.Task) {}

func (noopProgressObserver) OnTerminal(*storage.Apply, []*storage.Task) {}

func TestResumeClaimedApplyRoutesRecoveredObserver(t *testing.T) {
	deploymentClient := &mockTernClient{}
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	svc := New(&mockStorageWithApplyStores{
		plans:   &staticPlanStore{},
		applies: &staticApplyStore{},
	}, &ServerConfig{}, map[string]tern.Client{
		"east/staging": deploymentClient,
	}, logger)
	observer := noopProgressObserver{}
	svc.OnApplyRecovered = func(apply *storage.Apply) {
		svc.SetApplyObserver(apply.Database, apply.Deployment, apply.Environment, apply.ID, observer)
	}
	apply := &storage.Apply{
		ID:              42,
		ApplyIdentifier: "apply-42",
		Database:        "appdb",
		Deployment:      "east",
		Environment:     "staging",
		State:           state.Apply.Pending,
	}

	resumed, err := svc.resumeClaimedApply(t.Context(), 1, apply, 0, "")

	require.NoError(t, err)
	assert.True(t, resumed)
	assert.Same(t, apply, deploymentClient.resumeApply)
	assert.Equal(t, int64(42), deploymentClient.observerApplyID)
	assert.Equal(t, observer, deploymentClient.observer)
}

// A multi-operation drive must not register the per-driver progress/terminal
// observer: the aggregate terminal summary is published once by the projection
// CAS winner, not per deployment. resumeClaimedApplyWithOptions suppresses the
// OnApplyRecovered hook so no observer is set for the drive.
func TestResumeClaimedApplyWithOptions_SuppressesRecoveredObserverForMultiOp(t *testing.T) {
	deploymentClient := &mockTernClient{}
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	svc := New(&mockStorageWithApplyStores{
		plans:   &staticPlanStore{},
		applies: &staticApplyStore{},
	}, &ServerConfig{}, map[string]tern.Client{
		"east/staging": deploymentClient,
	}, logger)
	observerSet := false
	svc.OnApplyRecovered = func(apply *storage.Apply) {
		observerSet = true
		svc.SetApplyObserver(apply.Database, apply.Deployment, apply.Environment, apply.ID, noopProgressObserver{})
	}
	apply := &storage.Apply{
		ID:              42,
		ApplyIdentifier: "apply-42",
		Database:        "appdb",
		Deployment:      "east",
		Environment:     "staging",
		State:           state.Apply.Pending,
	}

	resumed, err := svc.resumeClaimedApplyWithOptions(t.Context(), 1, apply, 0, "east",
		resumeClaimedApplyOptions{suppressRecoveredObserver: true})

	require.NoError(t, err)
	assert.True(t, resumed)
	assert.Same(t, apply, deploymentClient.resumeApply)
	assert.False(t, observerSet, "a multi-op drive must not fire the per-driver observer hook")
	assert.Zero(t, deploymentClient.observerApplyID, "no observer must be registered for a multi-op drive")
	assert.Nil(t, deploymentClient.observer)
}

// A driver that claims a stopped apply tells the webhook handler, so the PR
// Check Run can leave "stopped" as the apply starts again. It does so on both
// drive shapes: a multi-operation rollout suppresses the per-driver observer,
// but leaves its stop the same way a single apply does. An apply claimed from
// any other state is not leaving a stop and does not fire it.
func TestResumeClaimedApplyWithOptions_ReportsAStoppedApplyClaim(t *testing.T) {
	cases := []struct {
		name         string
		claimedFrom  string
		suppressHook bool
		wantClaimed  bool
	}{
		{name: "single-operation drive of a stopped apply", claimedFrom: state.Apply.Stopped, wantClaimed: true},
		{name: "multi-operation drive of a stopped rollout", claimedFrom: state.Apply.Stopped, suppressHook: true, wantClaimed: true},
		{name: "drive of a pending apply", claimedFrom: state.Apply.Pending},
		{name: "drive of a running apply recovered after a crash", claimedFrom: state.Apply.Running},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			deploymentClient := &mockTernClient{}
			logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
			svc := New(&mockStorageWithApplyStores{
				plans:   &staticPlanStore{},
				applies: &staticApplyStore{},
			}, &ServerConfig{}, map[string]tern.Client{
				"east/staging": deploymentClient,
			}, logger)
			var claimed []*storage.Apply
			svc.OnStoppedApplyClaimed = func(apply *storage.Apply) { claimed = append(claimed, apply) }
			apply := &storage.Apply{
				ID:              42,
				ApplyIdentifier: "apply-42",
				Database:        "appdb",
				Deployment:      "east",
				Environment:     "staging",
				State:           tc.claimedFrom,
			}

			resumed, err := svc.resumeClaimedApplyWithOptions(t.Context(), 1, apply, 0, "east",
				resumeClaimedApplyOptions{suppressRecoveredObserver: tc.suppressHook})

			require.NoError(t, err)
			assert.True(t, resumed)
			if !tc.wantClaimed {
				assert.Empty(t, claimed, "an apply claimed from %s is not leaving a stop", tc.claimedFrom)
				return
			}
			require.Len(t, claimed, 1, "the claim of a stopped apply is reported once")
			assert.Same(t, apply, claimed[0])
		})
	}
}

// An operator drive binds a drive-scoped logger once at the claim boundary, so
// every log line of the drive carries the apply's identity (apply_id, repo, pr,
// database, environment) and the effective deployment without each call site
// hand-listing them — including calls that pass no identity attrs at all, such
// as the missing-apply-log-store warning. Mutable state is not frozen into the
// bound logger: lines carry a state attribute only where the call site supplies
// the value that is current at emit time.
func TestResumeClaimedApply_DriveLogsCarryApplyIdentity(t *testing.T) {
	deploymentClient := &mockTernClient{}
	var logBuf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	svc := New(&mockStorageWithApplyStores{
		plans:   &staticPlanStore{},
		applies: &staticApplyStore{},
	}, &ServerConfig{}, map[string]tern.Client{
		"east/staging": deploymentClient,
	}, logger)
	apply := &storage.Apply{
		ID:              42,
		ApplyIdentifier: "apply-42",
		Database:        "appdb",
		DatabaseType:    "mysql",
		Deployment:      "east",
		Environment:     "staging",
		Repository:      "org/repo",
		PullRequest:     123,
		State:           state.Apply.Pending,
	}

	resumed, err := svc.resumeClaimedApply(t.Context(), 1, apply, 0, "")
	require.NoError(t, err)
	assert.True(t, resumed)

	lines := decodeLogLines(t, logBuf.Bytes())

	assertDriveIdentity := func(line map[string]any) {
		t.Helper()
		assert.Equal(t, "apply-42", line["apply_id"])
		assert.Equal(t, "appdb", line["database"])
		assert.Equal(t, "mysql", line["database_type"])
		assert.Equal(t, "staging", line["environment"])
		assert.Equal(t, "org/repo", line["repo"])
		assert.Equal(t, float64(123), line["pr"])
		assert.Equal(t, "east", line["deployment"])
		assert.Equal(t, float64(1), line["driver"])
	}

	claimed := requireLogLine(t, lines, "operator: claimed apply")
	assertDriveIdentity(claimed)
	assert.Equal(t, state.Apply.Pending, claimed["state"],
		"claim line must snapshot the state current at claim time")

	// The call site passes only the message — every identity attr must come
	// from the bound logger.
	noStore := requireLogLine(t, lines, "operator: no apply log store configured; the apply's own log will not state that a driver claimed it")
	assertDriveIdentity(noStore)

	resumedLine := requireLogLine(t, lines, "operator: resumed apply")
	assertDriveIdentity(resumedLine)
	assert.Equal(t, state.Apply.Pending, resumedLine["previous_state"])
	assert.NotContains(t, resumedLine, "state",
		"mutable state must not be frozen into the bound drive logger")
}

// decodeLogLines parses newline-delimited slog JSON output into one map per line.
func decodeLogLines(t *testing.T, output []byte) []map[string]any {
	t.Helper()
	var lines []map[string]any
	for raw := range bytes.SplitSeq(bytes.TrimSpace(output), []byte("\n")) {
		if len(raw) == 0 {
			continue
		}
		var line map[string]any
		require.NoError(t, json.Unmarshal(raw, &line), "log output must be valid JSON: %s", raw)
		lines = append(lines, line)
	}
	return lines
}

// requireLogLine returns the first log line with the given message, failing the
// test when none exists.
func requireLogLine(t *testing.T, lines []map[string]any, msg string) map[string]any {
	t.Helper()
	for _, line := range lines {
		if line["msg"] == msg {
			return line
		}
	}
	require.Failf(t, "log line not found", "no log line with msg %q in %d lines", msg, len(lines))
	return nil
}

// TestMarkOperationFromApplyState_MirrorsFailedRetryable verifies that a parent
// apply in failed_retryable mirrors that state (not a terminal one) onto the
// operation row via UpdateState, leaving it reclaimable for retry. Returning
// marked=true lets the caller re-derive the parent state from its children.
func TestMarkOperationFromApplyState_MirrorsFailedRetryable(t *testing.T) {
	opStore := &recordingApplyOperationStore{}
	svc := newOperatorTestService(opStore)

	op := &storage.ApplyOperation{ID: 7, Deployment: "region-a"}
	apply := &storage.Apply{
		ID:              3,
		ApplyIdentifier: "apply-retryable",
		State:           state.Apply.FailedRetryable,
		Environment:     "staging",
	}

	marked, err := svc.markOperationFromApplyState(t.Context(), 1, op, apply)
	require.NoError(t, err)
	assert.True(t, marked, "failed_retryable parent must mark the operation so derived apply state is recomputed")
	assert.Equal(t, int64(7), opStore.updateStateID, "the claimed operation row must be the one updated")
	assert.Equal(t, state.Apply.FailedRetryable, opStore.updateStateValue,
		"failed_retryable must be mirrored down, not a terminal state")
}

// listingApplyOperationStore returns a fixed set of operation rows from
// ListByApply so the derived-apply-state projection can be exercised against a
// multi-deployment sibling set.
type listingApplyOperationStore struct {
	stubApplyOperationStore
	ops []*storage.ApplyOperation
}

func (s *listingApplyOperationStore) ListByApply(context.Context, int64) ([]*storage.ApplyOperation, error) {
	return s.ops, nil
}

// recordingApplyStore captures the projection persisted by UpdateDerivedState so
// the test can assert the derived state and completed_at stamping. swapped is
// returned to model whether the compare-and-swap matched the expected state.
// supersededBy is the handoff marker the stored row carries, which the
// projection reads from storage whatever the caller's copy says.
type recordingApplyStore struct {
	storage.ApplyStore
	updated       *storage.Apply
	expectedState string
	swapped       bool
	supersededBy  string
}

func (s *recordingApplyStore) GetSupersededBy(context.Context, int64) (string, error) {
	return s.supersededBy, nil
}

func (s *recordingApplyStore) UpdateDerivedState(_ context.Context, applyID int64, expectedState, newState, errorMessage string, startedAt, completedAt *time.Time) (bool, error) {
	s.expectedState = expectedState
	if !s.swapped {
		return false, nil
	}
	s.updated = &storage.Apply{
		ID:           applyID,
		State:        newState,
		ErrorMessage: errorMessage,
		StartedAt:    startedAt,
		CompletedAt:  completedAt,
	}
	return true, nil
}

func newOperatorStateTestService(opStore storage.ApplyOperationStore, applyStore storage.ApplyStore) *Service {
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	return New(&mockStorageWithApplyStoresAndOperations{applyOps: opStore, applies: applyStore}, testServerConfig(), nil, logger)
}

type mockStorageWithApplyStoresAndOperations struct {
	mockStorage
	applyOps  storage.ApplyOperationStore
	applies   storage.ApplyStore
	applyLogs storage.ApplyLogStore
}

func (m *mockStorageWithApplyStoresAndOperations) ApplyOperations() storage.ApplyOperationStore {
	return m.applyOps
}
func (m *mockStorageWithApplyStoresAndOperations) Applies() storage.ApplyStore { return m.applies }
func (m *mockStorageWithApplyStoresAndOperations) ApplyLogs() storage.ApplyLogStore {
	return m.applyLogs
}

// TestUpdateApplyStateFromOperations_ContinuePolicy verifies that the operator's
// apply-state writer projects the rollout policy over the sibling set: under
// on_failure "continue" a terminally failed deployment holds the apply running
// while a sibling is still pending, while the default policy fails closed and
// terminalizes the apply.
func TestUpdateApplyStateFromOperations_ContinuePolicy(t *testing.T) {
	cases := []struct {
		name      string
		ops       []*storage.ApplyOperation
		wantState string
		wantDone  bool
	}{
		{
			name: "continue holds the apply running_degraded past a failed deployment",
			ops: []*storage.ApplyOperation{
				{ID: 1, State: state.ApplyOperation.Failed, OnFailure: storage.OnFailureContinue},
				{ID: 2, State: state.ApplyOperation.Pending, OnFailure: storage.OnFailureContinue},
			},
			wantState: state.Apply.RunningDegraded,
			wantDone:  false,
		},
		{
			name: "default policy terminalizes the apply on a failed deployment",
			ops: []*storage.ApplyOperation{
				{ID: 1, State: state.ApplyOperation.Failed},
				{ID: 2, State: state.ApplyOperation.Pending},
			},
			wantState: state.Apply.Failed,
			wantDone:  true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			applyStore := &recordingApplyStore{swapped: true}
			svc := newOperatorStateTestService(&listingApplyOperationStore{ops: tc.ops}, applyStore)

			apply := &storage.Apply{
				ID:              3,
				ApplyIdentifier: "apply-projection",
				State:           state.Apply.Pending,
				Environment:     "staging",
			}

			_, err := svc.updateApplyStateFromOperations(t.Context(), 1, apply, allowLeaseScopedFailedReopen)
			require.NoError(t, err)
			require.NotNil(t, applyStore.updated, "derived state differs from current, so the apply must be persisted")
			assert.Equal(t, state.Apply.Pending, applyStore.expectedState, "the write must compare-and-swap on the state read before deriving")
			assert.Equal(t, tc.wantState, applyStore.updated.State)
			if tc.wantDone {
				assert.NotNil(t, applyStore.updated.CompletedAt, "terminal derived state stamps completed_at")
			} else {
				assert.Nil(t, applyStore.updated.CompletedAt, "non-terminal derived state leaves completed_at nil")
			}
		})
	}
}

// The projection is often the last writer standing on an apply — the drives
// that produced the operation states may be gone by the time it runs (a crashed
// driver, a lease-lost settle, stop reconciliation). When it swaps the parent
// state it must record the transition in the apply's own durable log so the
// timeline states how the derived state was reached; a projection that loses
// the compare-and-swap must not append a stale entry.
func TestUpdateApplyStateFromOperations_SwapAppendsDurableApplyLog(t *testing.T) {
	newService := func(swapped bool, applyLogs storage.ApplyLogStore) (*Service, *recordingApplyStore) {
		applyStore := &recordingApplyStore{swapped: swapped}
		logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
		svc := New(&mockStorageWithApplyStoresAndOperations{
			applyOps: &listingApplyOperationStore{ops: []*storage.ApplyOperation{
				{ID: 7, State: state.ApplyOperation.Cancelled},
			}},
			applies:   applyStore,
			applyLogs: applyLogs,
		}, testServerConfig(), nil, logger)
		return svc, applyStore
	}
	apply := func() *storage.Apply {
		return &storage.Apply{
			ID:              3,
			ApplyIdentifier: "apply-projection",
			State:           state.Apply.Running,
			Environment:     "staging",
		}
	}

	t.Run("swapped projection appends the transition", func(t *testing.T) {
		applyLogs := &capturingApplyLogStore{}
		svc, _ := newService(true, applyLogs)

		result, err := svc.updateApplyStateFromOperations(t.Context(), 1, apply(), rejectFailedApplyReopen)
		require.NoError(t, err)
		require.True(t, result.Swapped, "the projection must win the compare-and-swap in this scenario")

		require.Len(t, applyLogs.logs, 1, "a swapped projection must append exactly one durable log entry")
		entry := applyLogs.logs[0]
		assert.Equal(t, int64(3), entry.ApplyID)
		assert.Equal(t, storage.LogLevelInfo, entry.Level)
		assert.Equal(t, storage.LogEventStateTransition, entry.EventType)
		assert.Equal(t, storage.LogSourceSchemaBot, entry.Source)
		assert.Equal(t, state.Apply.Running, entry.OldState)
		assert.Equal(t, state.Apply.Cancelled, entry.NewState)
		assert.Contains(t, entry.Message, "derived")
		assert.Contains(t, entry.Message, state.Apply.Cancelled)
		assert.True(t, entry.ApplyWide, "the parent's state belongs to every target, not to the operation whose drive projected it")
	})

	t.Run("lost compare-and-swap appends nothing", func(t *testing.T) {
		applyLogs := &capturingApplyLogStore{}
		svc, _ := newService(false, applyLogs)

		result, err := svc.updateApplyStateFromOperations(t.Context(), 1, apply(), rejectFailedApplyReopen)
		require.NoError(t, err)
		require.False(t, result.Swapped)

		assert.Empty(t, applyLogs.logs, "a stale projection must not write a misleading transition entry")
	})

	t.Run("swap that only stamps started_at appends nothing", func(t *testing.T) {
		applyLogs := &capturingApplyLogStore{}
		applyStore := &recordingApplyStore{swapped: true}
		logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
		svc := New(&mockStorageWithApplyStoresAndOperations{
			applyOps: &listingApplyOperationStore{ops: []*storage.ApplyOperation{
				{ID: 7, State: state.ApplyOperation.Running},
			}},
			applies:   applyStore,
			applyLogs: applyLogs,
		}, testServerConfig(), nil, logger)

		result, err := svc.updateApplyStateFromOperations(t.Context(), 1, apply(), rejectFailedApplyReopen)
		require.NoError(t, err)
		require.True(t, result.Swapped, "the started_at stamp must win the compare-and-swap in this scenario")

		assert.Empty(t, applyLogs.logs, "a swap that leaves the state unchanged is not a state transition")
	})
}

// TestUpdateApplyStateFromOperations_ManifestGatesCompletion verifies that an
// apply carrying a generation manifest reaches a whole-generation verdict only
// when every declared operation has attached and finished. A deployment-keyed
// apply's operations attach one dispatch at a time, so the projection must not
// read "all attached operations succeeded" (or "an attached operation
// reverted") as the generation's outcome while declared siblings are still on
// their way — it holds the apply running instead, for completed and reverted
// alike. Once a newer generation has taken over the apply's work, recorded on
// the stored row, the missing siblings can no longer arrive, so the hold ends
// and the verdict is the one over what attached.
// Failure verdicts pass through unheld, and an apply without a manifest keeps
// the attached-rows-only semantics.
func TestUpdateApplyStateFromOperations_ManifestGatesCompletion(t *testing.T) {
	const shardA, shardB = "ns/-80/users", "ns/80-/users"
	cases := []struct {
		name         string
		manifest     []string
		ops          []*storage.ApplyOperation
		supersededBy string
		wantState    string
		wantDone     bool
	}{
		{
			name:     "completed attached subset holds the apply running",
			manifest: []string{shardA, shardB},
			ops: []*storage.ApplyOperation{
				{ID: 1, OperationKey: shardA, State: state.ApplyOperation.Completed},
			},
			wantState: state.Apply.Running,
			wantDone:  false,
		},
		{
			name:     "a newer generation taking over the work settles the completed attached subset",
			manifest: []string{shardA, shardB},
			ops: []*storage.ApplyOperation{
				{ID: 1, OperationKey: shardA, State: state.ApplyOperation.Completed},
			},
			supersededBy: "apply-newer",
			wantState:    state.Apply.Completed,
			wantDone:     true,
		},
		{
			name:     "full manifest attached and completed completes the apply",
			manifest: []string{shardA, shardB},
			ops: []*storage.ApplyOperation{
				{ID: 1, OperationKey: shardA, State: state.ApplyOperation.Completed},
				{ID: 2, OperationKey: shardB, State: state.ApplyOperation.Completed},
			},
			wantState: state.Apply.Completed,
			wantDone:  true,
		},
		{
			name:     "reverted attached subset holds the apply running",
			manifest: []string{shardA, shardB},
			ops: []*storage.ApplyOperation{
				{ID: 1, OperationKey: shardA, State: state.ApplyOperation.Reverted},
			},
			wantState: state.Apply.Running,
			wantDone:  false,
		},
		{
			name:     "full manifest attached with a revert takes the reverted verdict",
			manifest: []string{shardA, shardB},
			ops: []*storage.ApplyOperation{
				{ID: 1, OperationKey: shardA, State: state.ApplyOperation.Reverted},
				{ID: 2, OperationKey: shardB, State: state.ApplyOperation.Completed},
			},
			wantState: state.Apply.Reverted,
			wantDone:  true,
		},
		{
			name:     "failure passes through while manifest operations are missing",
			manifest: []string{shardA, shardB},
			ops: []*storage.ApplyOperation{
				{ID: 1, OperationKey: shardA, State: state.ApplyOperation.Failed},
			},
			wantState: state.Apply.Failed,
			wantDone:  true,
		},
		{
			name:     "no manifest keeps attached-rows-only completion",
			manifest: nil,
			ops: []*storage.ApplyOperation{
				{ID: 1, OperationKey: shardA, State: state.ApplyOperation.Completed},
			},
			wantState: state.Apply.Completed,
			wantDone:  true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			applyStore := &recordingApplyStore{swapped: true, supersededBy: tc.supersededBy}
			svc := newOperatorStateTestService(&listingApplyOperationStore{ops: tc.ops}, applyStore)

			apply := &storage.Apply{
				ID:                    3,
				ApplyIdentifier:       "apply-manifest",
				State:                 state.Apply.Pending,
				Environment:           "staging",
				ExpectedOperationKeys: tc.manifest,
			}

			result, err := svc.updateApplyStateFromOperations(t.Context(), 1, apply, allowLeaseScopedFailedReopen)
			require.NoError(t, err)
			require.NotNil(t, applyStore.updated, "derived state differs from pending, so the apply must be persisted")
			assert.Equal(t, tc.wantState, applyStore.updated.State)
			assert.Equal(t, tc.wantDone, result.BecameTerminal)
			if tc.wantDone {
				assert.NotNil(t, applyStore.updated.CompletedAt, "terminal derived state stamps completed_at")
			} else {
				assert.Nil(t, applyStore.updated.CompletedAt, "a held apply must not carry a completion time")
			}
		})
	}
}

// A held apply already projected to running must not be rewritten on every
// poll: when the manifest gate holds completion and the apply is already
// running, the projection is a no-op rather than a repeated swap.
func TestUpdateApplyStateFromOperations_ManifestHoldIsStableWhileRunning(t *testing.T) {
	applyStore := &recordingApplyStore{swapped: true}
	svc := newOperatorStateTestService(&listingApplyOperationStore{ops: []*storage.ApplyOperation{
		{ID: 1, OperationKey: "ns/-80/users", State: state.ApplyOperation.Completed},
	}}, applyStore)

	apply := &storage.Apply{
		ID:                    3,
		ApplyIdentifier:       "apply-manifest-stable",
		State:                 state.Apply.Running,
		Environment:           "staging",
		ExpectedOperationKeys: []string{"ns/-80/users", "ns/80-/users"},
		StartedAt:             &time.Time{},
	}

	result, err := svc.updateApplyStateFromOperations(t.Context(), 1, apply, allowLeaseScopedFailedReopen)
	require.NoError(t, err)
	assert.False(t, result.Swapped, "holding at the current running state is not a swap")
	assert.Nil(t, applyStore.updated, "a stable hold must not rewrite the apply row")
	assert.Equal(t, state.Apply.Running, result.DerivedState)
	assert.True(t, result.ManifestHeld,
		"the result must mark the manifest hold so callers can tell a held rollout from a stranded parent")
}

// releaseLatchControlStore returns a fixed release latch from GetByOperation so
// the operator's apply-state writer can be driven with or without a release. It
// records the queried applyID so a test can assert the latch is read for the
// apply being projected, not some other apply.
type releaseLatchControlStore struct {
	storage.ControlRequestStore
	release        *storage.ApplyControlRequest
	queriedApply   int64
	queriedRelease bool
}

func (s *releaseLatchControlStore) GetByOperation(_ context.Context, applyID int64, op storage.ControlOperation) (*storage.ApplyControlRequest, error) {
	if op == storage.ControlOperationRelease {
		s.queriedApply = applyID
		s.queriedRelease = true
		return s.release, nil
	}
	return nil, nil
}

// TestUpdateApplyStateFromOperations_PausePolicy verifies the operator projects
// the release latch over an on_failure "pause" rollout: an unreleased pause
// holds the apply paused while a later sibling is still pending, and an operator
// release latches the rollout open so the same failure projects running_degraded
// like continue.
func TestUpdateApplyStateFromOperations_PausePolicy(t *testing.T) {
	ops := []*storage.ApplyOperation{
		{ID: 1, State: state.ApplyOperation.Failed, OnFailure: storage.OnFailurePause},
		{ID: 2, State: state.ApplyOperation.Pending, OnFailure: storage.OnFailurePause},
	}
	cases := []struct {
		name      string
		release   *storage.ApplyControlRequest
		wantState string
	}{
		{
			name:      "unreleased pause holds the apply paused",
			release:   nil,
			wantState: state.Apply.Paused,
		},
		{
			name:      "released pause projects running_degraded like continue",
			release:   &storage.ApplyControlRequest{Operation: storage.ControlOperationRelease, Status: storage.ControlRequestCompleted},
			wantState: state.Apply.RunningDegraded,
		},
		{
			name:      "failed release does not latch and stays paused",
			release:   &storage.ApplyControlRequest{Operation: storage.ControlOperationRelease, Status: storage.ControlRequestFailed},
			wantState: state.Apply.Paused,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			applyStore := &recordingApplyStore{swapped: true}
			control := &releaseLatchControlStore{release: tc.release}
			logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
			svc := New(&mockStorageWithControlAndOps{
				applies:  applyStore,
				applyOps: &listingApplyOperationStore{ops: ops},
				control:  control,
			}, testServerConfig(), nil, logger)

			apply := &storage.Apply{
				ID:              3,
				ApplyIdentifier: "apply-pause",
				State:           state.Apply.Pending,
				Environment:     "staging",
			}

			_, err := svc.updateApplyStateFromOperations(t.Context(), 1, apply, allowLeaseScopedFailedReopen)
			require.NoError(t, err)
			require.NotNil(t, applyStore.updated)
			assert.Equal(t, tc.wantState, applyStore.updated.State)
			require.True(t, control.queriedRelease, "a pause rollout must read the release latch")
			assert.Equal(t, apply.ID, control.queriedApply, "the release latch must be read for the apply being projected")
		})
	}
}

// TestUpdateApplyStateFromOperations_NoPauseSkipsReleaseLatch verifies the
// operator does not read the release latch when no operation uses on_failure
// pause: a non-pause rollout's projection cannot depend on a release, so it pays
// neither the read nor its failure mode.
func TestUpdateApplyStateFromOperations_NoPauseSkipsReleaseLatch(t *testing.T) {
	applyStore := &recordingApplyStore{swapped: true}
	control := &releaseLatchControlStore{}
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	svc := New(&mockStorageWithControlAndOps{
		applies: applyStore,
		applyOps: &listingApplyOperationStore{ops: []*storage.ApplyOperation{
			{ID: 1, State: state.ApplyOperation.Failed, OnFailure: storage.OnFailureContinue},
			{ID: 2, State: state.ApplyOperation.Pending, OnFailure: storage.OnFailureContinue},
		}},
		control: control,
	}, testServerConfig(), nil, logger)

	apply := &storage.Apply{
		ID:              3,
		ApplyIdentifier: "apply-continue",
		State:           state.Apply.Pending,
		Environment:     "staging",
	}

	_, err := svc.updateApplyStateFromOperations(t.Context(), 1, apply, allowLeaseScopedFailedReopen)
	require.NoError(t, err)
	assert.False(t, control.queriedRelease, "a rollout with no pause operation must not read the release latch")
}

func TestUpdateApplyStateFromOperations_FinalizerPendingIsNonTerminal(t *testing.T) {
	applyStore := &recordingApplyStore{swapped: true}
	svc := newOperatorStateTestService(&listingApplyOperationStore{ops: []*storage.ApplyOperation{
		{ID: 1, State: state.ApplyOperation.Completed, OperationKind: storage.ApplyOperationKindWork},
		{ID: 2, State: state.ApplyOperation.Completed, OperationKind: storage.ApplyOperationKindWork},
		{ID: 3, State: state.ApplyOperation.Pending, OperationKind: storage.ApplyOperationKindGroupFinalizer},
	}}, applyStore)

	apply := &storage.Apply{
		ID:              3,
		ApplyIdentifier: "apply-finalizer-pending",
		State:           state.Apply.Running,
		Environment:     "staging",
	}

	_, err := svc.updateApplyStateFromOperations(t.Context(), 1, apply, allowLeaseScopedFailedReopen)
	require.NoError(t, err)
	require.NotNil(t, applyStore.updated, "the pending finalizer must keep the aggregate non-terminal")
	assert.Equal(t, state.Apply.Running, applyStore.updated.State, "completed work leaves the apply running while its finalizer waits to be claimed")
	assert.Nil(t, applyStore.updated.CompletedAt)
}

// TestUpdateApplyStateFromOperations_ReopenFailedGuard verifies the terminal
// guard's reopen exception. Under on_failure "continue" a sibling failure can
// terminalize the parent apply to failed before the rollout settles; once a
// live sibling still derives the projection running_degraded, a lease-holding
// caller may reopen the parent failed → running_degraded so the remaining
// siblings run to completion. The exception is deliberately narrow: only a
// failed parent over a genuinely failed child base may reopen, only to
// running_degraded, and only when the caller holds the apply lease. Every other
// terminal-to-non-terminal transition
// — including reviving a failed parent from an unscoped reconciliation path, and
// any genuinely terminal verdict (completed/cancelled/reverted) — stays an error.
func TestUpdateApplyStateFromOperations_ReopenFailedGuard(t *testing.T) {
	cases := []struct {
		name       string
		parent     string
		ops        []*storage.ApplyOperation
		reopen     failedApplyReopenPolicy
		wantErr    bool
		wantState  string
		wantUpdate bool
	}{
		{
			name:   "lease-scoped reopen holds the failed apply running_degraded for a live sibling",
			parent: state.Apply.Failed,
			ops: []*storage.ApplyOperation{
				{ID: 1, State: state.ApplyOperation.Failed, OnFailure: storage.OnFailureContinue},
				{ID: 2, State: state.ApplyOperation.Running, OnFailure: storage.OnFailureContinue},
			},
			reopen:     allowLeaseScopedFailedReopen,
			wantState:  state.Apply.RunningDegraded,
			wantUpdate: true,
		},
		{
			name:   "unscoped reconciliation refuses to revive a failed apply",
			parent: state.Apply.Failed,
			ops: []*storage.ApplyOperation{
				{ID: 1, State: state.ApplyOperation.Failed, OnFailure: storage.OnFailureContinue},
				{ID: 2, State: state.ApplyOperation.Running, OnFailure: storage.OnFailureContinue},
			},
			reopen:  rejectFailedApplyReopen,
			wantErr: true,
		},
		{
			name:   "completed apply is never revived even with the lease",
			parent: state.Apply.Completed,
			ops: []*storage.ApplyOperation{
				{ID: 1, State: state.ApplyOperation.Running, OnFailure: storage.OnFailureContinue},
				{ID: 2, State: state.ApplyOperation.Completed, OnFailure: storage.OnFailureContinue},
			},
			reopen:  allowLeaseScopedFailedReopen,
			wantErr: true,
		},
		{
			name:   "stale failed apply over a non-failed child base is not reopened",
			parent: state.Apply.Failed,
			ops: []*storage.ApplyOperation{
				{ID: 1, State: state.ApplyOperation.Running, OnFailure: storage.OnFailureContinue},
				{ID: 2, State: state.ApplyOperation.Completed, OnFailure: storage.OnFailureContinue},
			},
			reopen:  allowLeaseScopedFailedReopen,
			wantErr: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			applyStore := &recordingApplyStore{swapped: true}
			svc := newOperatorStateTestService(&listingApplyOperationStore{ops: tc.ops}, applyStore)

			// A terminal parent always carries a stamped completed_at; seed one
			// so the reopen-clears-completed_at assertion is meaningful.
			completedAt := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
			apply := &storage.Apply{
				ID:              7,
				ApplyIdentifier: "apply-reopen",
				State:           tc.parent,
				Environment:     "staging",
				CompletedAt:     &completedAt,
			}

			_, err := svc.updateApplyStateFromOperations(t.Context(), 1, apply, tc.reopen)
			if tc.wantErr {
				require.Error(t, err)
				assert.Nil(t, applyStore.updated, "a rejected transition must not persist the apply")
				return
			}
			require.NoError(t, err)
			if !tc.wantUpdate {
				assert.Nil(t, applyStore.updated)
				return
			}
			require.NotNil(t, applyStore.updated, "a reopened apply must be persisted")
			assert.Equal(t, tc.wantState, applyStore.updated.State)
			assert.Nil(t, applyStore.updated.CompletedAt, "a reopened running apply clears completed_at")
		})
	}
}

// stubTaskStore returns a fixed task set for GetByApplyOperationID so an
// operation's own drive result can be derived from its tasks.
type stubTaskStore struct {
	storage.TaskStore
	tasks []*storage.Task
}

func (s *stubTaskStore) GetByApplyOperationID(context.Context, int64) ([]*storage.Task, error) {
	return s.tasks, nil
}

// markFailedRecordingApplyOperationStore records MarkFailed so a test can assert
// the operation row was persisted failed with its own task's message.
type markFailedRecordingApplyOperationStore struct {
	stubApplyOperationStore
	called    bool
	failedID  int64
	failedMsg string
}

func (s *markFailedRecordingApplyOperationStore) MarkFailed(_ context.Context, id int64, errMsg string) error {
	s.called = true
	s.failedID = id
	s.failedMsg = errMsg
	return nil
}

type mockStorageWithTasksAndOperations struct {
	mockStorage
	tasks    storage.TaskStore
	applyOps storage.ApplyOperationStore
}

func (m *mockStorageWithTasksAndOperations) Tasks() storage.TaskStore { return m.tasks }

func (m *mockStorageWithTasksAndOperations) ApplyOperations() storage.ApplyOperationStore {
	return m.applyOps
}

// TestMarkOperationFromOwnResult_PersistsFailedIndependentOfParent verifies that
// the drive path records a failed deployment from the operation's OWN tasks
// regardless of the parent apply's state. Under the on_failure "continue"
// projection the parent is held running while sibling deployments are still in
// flight; deriving the operation from its own failing task still marks the row
// failed (with that task's message) rather than leaving it claimable to be
// re-driven, so the deployment-order gate and the parent re-derivation observe
// the real outcome.
func TestMarkOperationFromOwnResult_PersistsFailedIndependentOfParent(t *testing.T) {
	opStore := &markFailedRecordingApplyOperationStore{}
	taskStore := &stubTaskStore{tasks: []*storage.Task{
		{State: state.Task.Completed},
		{State: state.Task.Failed, ErrorMessage: "spirit: cutover failed"},
	}}
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	svc := New(&mockStorageWithTasksAndOperations{tasks: taskStore, applyOps: opStore}, testServerConfig(), nil, logger)

	op := &storage.ApplyOperation{ID: 9, Deployment: "region-b", OnFailure: storage.OnFailureContinue}

	marked, err := svc.markOperationFromOwnResult(t.Context(), 1, op)
	require.NoError(t, err)
	assert.True(t, marked, "a failed operation must be durably recorded so it is not re-claimed")
	assert.True(t, opStore.called, "the operation row must be marked failed from its own tasks")
	assert.Equal(t, int64(9), opStore.failedID, "the claimed operation row must be the one marked failed")
	assert.Equal(t, "spirit: cutover failed", opStore.failedMsg,
		"the failure message must come from the operation's own failing task")
}

// TestMarkOperationFromOwnResult_LeavesNonTerminalClaimable verifies that an
// operation whose own tasks are still running is left claimable (marked=false,
// no terminal write) so a later poll re-leases and resumes it, rather than being
// prematurely terminalized from a still-in-flight drive.
func TestMarkOperationFromOwnResult_LeavesNonTerminalClaimable(t *testing.T) {
	opStore := &markFailedRecordingApplyOperationStore{}
	taskStore := &stubTaskStore{tasks: []*storage.Task{
		{State: state.Task.Running},
		{State: state.Task.Completed},
	}}
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	svc := New(&mockStorageWithTasksAndOperations{tasks: taskStore, applyOps: opStore}, testServerConfig(), nil, logger)

	op := &storage.ApplyOperation{ID: 11, Deployment: "region-c", OnFailure: storage.OnFailureContinue}

	marked, err := svc.markOperationFromOwnResult(t.Context(), 1, op)
	require.NoError(t, err)
	assert.False(t, marked, "a still-running operation must be left claimable for a later poll")
	assert.False(t, opStore.called, "no terminal write should occur for a non-terminal operation")
}

// updateStateRecordingApplyOperationStore records UpdateState so a test can
// assert a parked operation is persisted at waiting_for_cutover (completed_at nil).
type updateStateRecordingApplyOperationStore struct {
	stubApplyOperationStore
	called       bool
	updatedID    int64
	updatedState string
}

func (s *updateStateRecordingApplyOperationStore) UpdateState(_ context.Context, id int64, newState string) error {
	s.called = true
	s.updatedID = id
	s.updatedState = newState
	return nil
}

// TestMarkOperationFromOwnResult_PersistsWaitingForCutover verifies that an
// operation whose own tasks have parked at the cutover barrier is durably
// recorded at waiting_for_cutover via UpdateState (not a terminal write), so the
// row survives the copy drive's release and the deployment-ordered cutover claim
// can pick it up later.
func TestMarkOperationFromOwnResult_PersistsWaitingForCutover(t *testing.T) {
	opStore := &updateStateRecordingApplyOperationStore{}
	taskStore := &stubTaskStore{tasks: []*storage.Task{
		{State: state.Task.WaitingForCutover},
		{State: state.Task.WaitingForCutover},
	}}
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	svc := New(&mockStorageWithTasksAndOperations{tasks: taskStore, applyOps: opStore}, testServerConfig(), nil, logger)

	op := &storage.ApplyOperation{ID: 13, Deployment: "region-d", CutoverPolicy: storage.CutoverPolicyBarrier}

	marked, err := svc.markOperationFromOwnResult(t.Context(), 1, op)
	require.NoError(t, err)
	assert.True(t, marked, "a parked operation must be durably recorded so the copy claim does not re-drive it")
	assert.True(t, opStore.called, "the operation row must be updated to waiting_for_cutover from its own tasks")
	assert.Equal(t, int64(13), opStore.updatedID)
	assert.True(t, state.IsState(opStore.updatedState, state.Apply.WaitingForCutover),
		"the parked operation must be persisted at waiting_for_cutover, got %q", opStore.updatedState)
}

// TestUpdateApplyStateFromOperations_StampsAggregateFailureMessage verifies that
// when the rollout settles to failed the parent apply's ErrorMessage is surfaced
// from the first failed operation, not from the last-driven (here, successful)
// sibling. The failing deployment ran first and the apply carries no prior
// message; the derived failed verdict must be accompanied by that deployment's
// reason so an operator sees why the apply failed.
func TestUpdateApplyStateFromOperations_StampsAggregateFailureMessage(t *testing.T) {
	ops := []*storage.ApplyOperation{
		{ID: 1, Deployment: "region-a", State: state.ApplyOperation.Failed, ErrorMessage: "spirit: cutover failed"},
		{ID: 2, Deployment: "region-b", State: state.ApplyOperation.Completed},
	}
	applyStore := &recordingApplyStore{swapped: true}
	svc := newOperatorStateTestService(&listingApplyOperationStore{ops: ops}, applyStore)

	apply := &storage.Apply{
		ID:              3,
		ApplyIdentifier: "apply-projection",
		State:           state.Apply.Running,
		Environment:     "staging",
	}

	_, err := svc.updateApplyStateFromOperations(t.Context(), 1, apply, allowLeaseScopedFailedReopen)
	require.NoError(t, err)
	require.NotNil(t, applyStore.updated, "derived failed state differs from running, so the apply must be persisted")
	assert.Equal(t, state.Apply.Failed, applyStore.updated.State)
	assert.Equal(t, "deployment region-a failed: spirit: cutover failed", applyStore.updated.ErrorMessage,
		"the failure reason must come from the failed operation, not the successful last sibling")
}

// TestUpdateApplyStateFromOperations_FirstFailedDeploymentWins verifies that
// when more than one deployment fails the surfaced reason comes from the first
// failed operation in deployment order — the order ListByApply returns rows in,
// matching the order the claim gate drives them. The rollout's failure verdict
// is the first failure, so a later failed sibling's message must not override it.
func TestUpdateApplyStateFromOperations_FirstFailedDeploymentWins(t *testing.T) {
	ops := []*storage.ApplyOperation{
		{ID: 1, Deployment: "region-a", State: state.ApplyOperation.Failed, ErrorMessage: "spirit: region-a cutover failed"},
		{ID: 2, Deployment: "region-b", State: state.ApplyOperation.Failed, ErrorMessage: "spirit: region-b cutover failed"},
	}
	applyStore := &recordingApplyStore{swapped: true}
	svc := newOperatorStateTestService(&listingApplyOperationStore{ops: ops}, applyStore)

	apply := &storage.Apply{
		ID:              3,
		ApplyIdentifier: "apply-projection",
		State:           state.Apply.Running,
		Environment:     "staging",
	}

	_, err := svc.updateApplyStateFromOperations(t.Context(), 1, apply, allowLeaseScopedFailedReopen)
	require.NoError(t, err)
	require.NotNil(t, applyStore.updated)
	assert.Equal(t, state.Apply.Failed, applyStore.updated.State)
	assert.Equal(t, "deployment region-a failed: spirit: region-a cutover failed", applyStore.updated.ErrorMessage,
		"the reason must come from the first failed deployment in order, not a later failed sibling")
}

// TestUpdateApplyStateFromOperations_FailureNamesTheTarget verifies that when
// one deployment addresses several targets, the surfaced reason names the
// target that failed, since the deployment alone does not say which one did.
func TestUpdateApplyStateFromOperations_FailureNamesTheTarget(t *testing.T) {
	ops := []*storage.ApplyOperation{
		{ID: 1, Deployment: "region-a", Target: "orders-001", State: state.ApplyOperation.Completed},
		{ID: 2, Deployment: "region-a", Target: "orders-002", State: state.ApplyOperation.Failed, ErrorMessage: "spirit: duplicate entry"},
		{ID: 3, Deployment: "region-a", Target: "orders-003", State: state.ApplyOperation.Cancelled},
	}
	applyStore := &recordingApplyStore{swapped: true}
	svc := newOperatorStateTestService(&listingApplyOperationStore{ops: ops}, applyStore)

	apply := &storage.Apply{
		ID:              3,
		ApplyIdentifier: "apply-projection",
		State:           state.Apply.Running,
		Environment:     "staging",
	}

	_, err := svc.updateApplyStateFromOperations(t.Context(), 1, apply, allowLeaseScopedFailedReopen)
	require.NoError(t, err)
	require.NotNil(t, applyStore.updated)
	assert.Equal(t, state.Apply.Failed, applyStore.updated.State)
	assert.Equal(t, "target orders-002 on deployment region-a failed: spirit: duplicate entry", applyStore.updated.ErrorMessage)
}

// TestUpdateApplyStateFromOperations_KeepsExistingMessageWhenNoOperationCarriesOne
// verifies that a derived failed verdict preserves the apply's existing message
// when no failed operation row carries one, rather than blanking the reason.
func TestUpdateApplyStateFromOperations_KeepsExistingMessageWhenNoOperationCarriesOne(t *testing.T) {
	ops := []*storage.ApplyOperation{
		{ID: 1, Deployment: "region-a", State: state.ApplyOperation.Failed},
		{ID: 2, Deployment: "region-b", State: state.ApplyOperation.Completed},
	}
	applyStore := &recordingApplyStore{swapped: true}
	svc := newOperatorStateTestService(&listingApplyOperationStore{ops: ops}, applyStore)

	apply := &storage.Apply{
		ID:              3,
		ApplyIdentifier: "apply-projection",
		State:           state.Apply.Running,
		Environment:     "staging",
		ErrorMessage:    "prior reason",
	}

	_, err := svc.updateApplyStateFromOperations(t.Context(), 1, apply, allowLeaseScopedFailedReopen)
	require.NoError(t, err)
	require.NotNil(t, applyStore.updated)
	assert.Equal(t, state.Apply.Failed, applyStore.updated.State)
	assert.Equal(t, "prior reason", applyStore.updated.ErrorMessage,
		"with no operation-level message the existing apply reason must be preserved")
}

// TestUpdateApplyStateFromOperations_StampsPauseReason verifies that when the
// rollout pauses for a retry the parent apply's ErrorMessage names the paused
// operation and its reason, so the pause can be triaged from the apply alone.
// A sharded namespace's group_finalizer pauses on a retryable deploy error
// while its sibling shard work completed; the derived failed_retryable verdict
// must carry that finalizer's deployment and reason, not the successful
// sibling's empty message.
func TestUpdateApplyStateFromOperations_StampsPauseReason(t *testing.T) {
	ops := []*storage.ApplyOperation{
		{ID: 1, Deployment: "region-a", Target: "orders-001", State: state.ApplyOperation.Completed},
		{ID: 2, Deployment: "region-a", Target: "orders-002", State: state.ApplyOperation.Completed},
		{ID: 3, Deployment: "region-a", OperationKind: storage.ApplyOperationKindGroupFinalizer, State: state.ApplyOperation.FailedRetryable, ErrorMessage: "vschema deploy endpoint unreachable"},
	}
	applyStore := &recordingApplyStore{swapped: true}
	svc := newOperatorStateTestService(&listingApplyOperationStore{ops: ops}, applyStore)

	apply := &storage.Apply{
		ID:              3,
		ApplyIdentifier: "apply-projection",
		State:           state.Apply.Running,
		Environment:     "staging",
	}

	_, err := svc.updateApplyStateFromOperations(t.Context(), 1, apply, allowLeaseScopedFailedReopen)
	require.NoError(t, err)
	require.NotNil(t, applyStore.updated, "derived failed_retryable differs from running, so the apply must be persisted")
	assert.Equal(t, state.Apply.FailedRetryable, applyStore.updated.State)
	assert.Equal(t, "deployment region-a paused for retry: vschema deploy endpoint unreachable", applyStore.updated.ErrorMessage,
		"the pause reason must come from the paused operation, not the completed siblings")
}

// TestUpdateApplyStateFromOperations_ClearsPauseReasonOnRetry verifies that
// when the retry claim moves the paused operation back to running and the
// projection takes the parent out of failed_retryable, the pause reason is
// cleared rather than carried onto an apply that is working again. The
// operation row's own reason was cleared by the redispatch, so the parent's
// stale copy would otherwise be the only place the cured error survived.
func TestUpdateApplyStateFromOperations_ClearsPauseReasonOnRetry(t *testing.T) {
	ops := []*storage.ApplyOperation{
		{ID: 1, Deployment: "region-a", Target: "orders-001", State: state.ApplyOperation.Completed},
		{ID: 2, Deployment: "region-a", OperationKind: storage.ApplyOperationKindGroupFinalizer, State: state.ApplyOperation.Running},
	}
	applyStore := &recordingApplyStore{swapped: true}
	svc := newOperatorStateTestService(&listingApplyOperationStore{ops: ops}, applyStore)

	apply := &storage.Apply{
		ID:              3,
		ApplyIdentifier: "apply-projection",
		State:           state.Apply.FailedRetryable,
		Environment:     "staging",
		ErrorMessage:    "deployment region-a paused for retry: vschema deploy endpoint unreachable",
	}

	_, err := svc.updateApplyStateFromOperations(t.Context(), 1, apply, allowLeaseScopedFailedReopen)
	require.NoError(t, err)
	require.NotNil(t, applyStore.updated, "derived running differs from failed_retryable, so the apply must be persisted")
	assert.Equal(t, state.Apply.Running, applyStore.updated.State)
	assert.Empty(t, applyStore.updated.ErrorMessage,
		"a pause reason must not outlive the pause it describes")
}

// TestUpdateApplyStateFromOperations_PauseReasonYieldsToFailure verifies that a
// rollout leaving its pause for a failed verdict reports the failure's reason:
// the retried finalizer completed, and a sibling that failed with a message
// replaces the pause reason, while a sibling that failed without one leaves no
// reason at all rather than the stale pause, since the apply did not fail for
// the reason it paused.
func TestUpdateApplyStateFromOperations_PauseReasonYieldsToFailure(t *testing.T) {
	pauseReason := "deployment region-a paused for retry: vschema deploy endpoint unreachable"
	cases := []struct {
		name        string
		failed      *storage.ApplyOperation
		wantMessage string
	}{
		{
			name:        "failed sibling with a reason",
			failed:      &storage.ApplyOperation{ID: 2, Deployment: "region-b", State: state.ApplyOperation.Failed, ErrorMessage: "spirit: cutover failed"},
			wantMessage: "deployment region-b failed: spirit: cutover failed",
		},
		{
			name:        "failed sibling without a reason",
			failed:      &storage.ApplyOperation{ID: 2, Deployment: "region-b", State: state.ApplyOperation.Failed},
			wantMessage: "",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ops := []*storage.ApplyOperation{
				{ID: 1, Deployment: "region-a", OperationKind: storage.ApplyOperationKindGroupFinalizer, State: state.ApplyOperation.Completed},
				tc.failed,
			}
			applyStore := &recordingApplyStore{swapped: true}
			svc := newOperatorStateTestService(&listingApplyOperationStore{ops: ops}, applyStore)

			apply := &storage.Apply{
				ID:              3,
				ApplyIdentifier: "apply-projection",
				State:           state.Apply.FailedRetryable,
				Environment:     "staging",
				ErrorMessage:    pauseReason,
			}

			_, err := svc.updateApplyStateFromOperations(t.Context(), 1, apply, allowLeaseScopedFailedReopen)
			require.NoError(t, err)
			require.NotNil(t, applyStore.updated)
			assert.Equal(t, state.Apply.Failed, applyStore.updated.State)
			assert.Equal(t, tc.wantMessage, applyStore.updated.ErrorMessage)
		})
	}
}

// TestUpdateApplyStateFromOperations_KeepsTaskFailureWhenLeavingPause verifies
// that a paused parent whose message names a task failure, rather than a pause
// reason the projection stamped, keeps that message when the rollout settles
// to failed from an operation carrying no reason of its own: the cause the
// apply paused for is still the cause it failed for. An operation that does
// carry a reason still replaces it.
func TestUpdateApplyStateFromOperations_KeepsTaskFailureWhenLeavingPause(t *testing.T) {
	taskFailure := "table orders failed: lock wait timeout"
	cases := []struct {
		name        string
		failed      *storage.ApplyOperation
		wantMessage string
	}{
		{
			name:        "failed operation without a reason",
			failed:      &storage.ApplyOperation{ID: 1, Deployment: "region-a", State: state.ApplyOperation.Failed},
			wantMessage: taskFailure,
		},
		{
			name:        "failed operation with a reason",
			failed:      &storage.ApplyOperation{ID: 1, Deployment: "region-a", State: state.ApplyOperation.Failed, ErrorMessage: "spirit: cutover failed"},
			wantMessage: "deployment region-a failed: spirit: cutover failed",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			applyStore := &recordingApplyStore{swapped: true}
			svc := newOperatorStateTestService(&listingApplyOperationStore{ops: []*storage.ApplyOperation{tc.failed}}, applyStore)

			apply := &storage.Apply{
				ID:              3,
				ApplyIdentifier: "apply-projection",
				State:           state.Apply.FailedRetryable,
				Environment:     "staging",
				ErrorMessage:    taskFailure,
			}

			_, err := svc.updateApplyStateFromOperations(t.Context(), 1, apply, allowLeaseScopedFailedReopen)
			require.NoError(t, err)
			require.NotNil(t, applyStore.updated)
			assert.Equal(t, state.Apply.Failed, applyStore.updated.State)
			assert.Equal(t, tc.wantMessage, applyStore.updated.ErrorMessage)
		})
	}
}

// TestUpdateApplyStateFromOperations_RefreshesPauseReasonWhilePaused verifies
// that a rollout which stays paused still has its reason kept current. Two
// deployments' finalizers paused; the retry of the first completed while the
// second is still paused, so the derived state holds at failed_retryable. The
// parent must now name the finalizer that is still paused rather than keep the
// cured one's reason, and a projection that changes neither state nor reason
// writes nothing.
func TestUpdateApplyStateFromOperations_RefreshesPauseReasonWhilePaused(t *testing.T) {
	startedAt := time.Now().Add(-time.Minute)
	regionBReason := "deployment region-b paused for retry: vschema deploy endpoint unreachable"
	cases := []struct {
		name        string
		message     string
		wantUpdated bool
	}{
		{
			name:        "reason names the cured finalizer",
			message:     "deployment region-a paused for retry: vschema deploy endpoint unreachable",
			wantUpdated: true,
		},
		{
			name:        "reason already names the paused finalizer",
			message:     regionBReason,
			wantUpdated: false,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ops := []*storage.ApplyOperation{
				{ID: 1, Deployment: "region-a", OperationKind: storage.ApplyOperationKindGroupFinalizer, State: state.ApplyOperation.Completed},
				{ID: 2, Deployment: "region-b", OperationKind: storage.ApplyOperationKindGroupFinalizer, State: state.ApplyOperation.FailedRetryable, ErrorMessage: "vschema deploy endpoint unreachable"},
			}
			applyStore := &recordingApplyStore{swapped: true}
			svc := newOperatorStateTestService(&listingApplyOperationStore{ops: ops}, applyStore)

			apply := &storage.Apply{
				ID:              3,
				ApplyIdentifier: "apply-projection",
				State:           state.Apply.FailedRetryable,
				Environment:     "staging",
				StartedAt:       &startedAt,
				ErrorMessage:    tc.message,
			}

			_, err := svc.updateApplyStateFromOperations(t.Context(), 1, apply, allowLeaseScopedFailedReopen)
			require.NoError(t, err)
			if !tc.wantUpdated {
				assert.Nil(t, applyStore.updated, "a projection that changes neither state nor reason must not write")
				return
			}
			require.NotNil(t, applyStore.updated, "the pause reason changed, so the apply must be persisted even though its state held")
			assert.Equal(t, state.Apply.FailedRetryable, applyStore.updated.State)
			assert.Equal(t, regionBReason, applyStore.updated.ErrorMessage,
				"the reason must name the finalizer that is still paused, not the one whose retry completed")
		})
	}
}

// TestUpdateApplyStateFromOperations_KeepsFailedMessageWhileFailed verifies
// that a failed verdict's message is written at the transition and left alone
// afterwards. A remote apply's row already carries the data plane's own failure
// message when the operator projects the aggregate, whose message qualifies the
// same failure with its deployment. The state holds at failed, so the
// projection must not rewrite the message the row already carries.
func TestUpdateApplyStateFromOperations_KeepsFailedMessageWhileFailed(t *testing.T) {
	startedAt := time.Now().Add(-time.Minute)
	completedAt := time.Now()
	remoteMessage := "remote schema change failed while checking target connectivity"
	ops := []*storage.ApplyOperation{
		{ID: 1, Deployment: "data-plane", State: state.ApplyOperation.Failed, ErrorMessage: remoteMessage},
	}
	applyStore := &recordingApplyStore{swapped: true}
	svc := newOperatorStateTestService(&listingApplyOperationStore{ops: ops}, applyStore)

	apply := &storage.Apply{
		ID:              3,
		ApplyIdentifier: "apply-projection",
		State:           state.Apply.Failed,
		Environment:     "staging",
		StartedAt:       &startedAt,
		CompletedAt:     &completedAt,
		ErrorMessage:    remoteMessage,
	}

	result, err := svc.updateApplyStateFromOperations(t.Context(), 1, apply, allowLeaseScopedFailedReopen)
	require.NoError(t, err)
	assert.False(t, result.Swapped)
	assert.Nil(t, applyStore.updated, "a failed apply whose state holds must keep the message its row already carries")
}

// TestUpdateApplyStateFromOperations_ReturnsProjectionResult verifies the
// structured projection result the writer returns: whether the compare-and-swap
// advanced the apply row, the previous and derived states, and whether the swap
// terminalized a previously non-terminal apply. Callers in the multi-deployment
// fan-out work key the single-publisher terminal summary off this result, so the
// fields must distinguish a winning terminal swap from a non-terminal swap, a
// no-op match, and a lost race.
func TestUpdateApplyStateFromOperations_ReturnsProjectionResult(t *testing.T) {
	startedAt := time.Now().Add(-time.Minute)
	cases := []struct {
		name     string
		ops      []*storage.ApplyOperation
		apply    *storage.Apply
		casMatch bool
		want     applyProjectionResult
	}{
		{
			name: "winning swap to terminal",
			ops: []*storage.ApplyOperation{
				{ID: 1, Deployment: "region-a", State: state.ApplyOperation.Failed, ErrorMessage: "boom"},
				{ID: 2, Deployment: "region-b", State: state.ApplyOperation.Completed},
			},
			apply:    &storage.Apply{ID: 3, ApplyIdentifier: "apply-a", State: state.Apply.Running, StartedAt: &startedAt},
			casMatch: true,
			want:     applyProjectionResult{Swapped: true, PreviousState: state.Apply.Running, DerivedState: state.Apply.Failed, BecameTerminal: true, OperationCount: 2, OwnsActiveAppliesGauge: true},
		},
		{
			name: "winning non-terminal swap",
			ops: []*storage.ApplyOperation{
				{ID: 1, Deployment: "region-a", State: state.ApplyOperation.Running},
				{ID: 2, Deployment: "region-b", State: state.ApplyOperation.Pending},
			},
			apply:    &storage.Apply{ID: 3, ApplyIdentifier: "apply-b", State: state.Apply.Pending},
			casMatch: true,
			want:     applyProjectionResult{Swapped: true, PreviousState: state.Apply.Pending, DerivedState: state.Apply.Running, BecameTerminal: false, OperationCount: 2, OwnsActiveAppliesGauge: true},
		},
		{
			name: "no-op match",
			ops: []*storage.ApplyOperation{
				{ID: 1, Deployment: "region-a", State: state.ApplyOperation.Running},
				{ID: 2, Deployment: "region-b", State: state.ApplyOperation.Running},
			},
			apply:    &storage.Apply{ID: 3, ApplyIdentifier: "apply-c", State: state.Apply.Running, StartedAt: &startedAt},
			casMatch: true,
			want:     applyProjectionResult{Swapped: false, PreviousState: state.Apply.Running, DerivedState: state.Apply.Running, BecameTerminal: false, OperationCount: 2, OwnsActiveAppliesGauge: true},
		},
		{
			name: "lost race",
			ops: []*storage.ApplyOperation{
				{ID: 1, Deployment: "region-a", State: state.ApplyOperation.Failed, ErrorMessage: "boom"},
				{ID: 2, Deployment: "region-b", State: state.ApplyOperation.Completed},
			},
			apply:    &storage.Apply{ID: 3, ApplyIdentifier: "apply-d", State: state.Apply.Running, StartedAt: &startedAt},
			casMatch: false,
			want:     applyProjectionResult{Swapped: false, PreviousState: state.Apply.Running, DerivedState: state.Apply.Failed, BecameTerminal: false, OperationCount: 2, OwnsActiveAppliesGauge: true},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			applyStore := &recordingApplyStore{swapped: tc.casMatch}
			svc := newOperatorStateTestService(&listingApplyOperationStore{ops: tc.ops}, applyStore)

			got, err := svc.updateApplyStateFromOperations(t.Context(), 1, tc.apply, allowLeaseScopedFailedReopen)
			require.NoError(t, err)
			assert.Equal(t, tc.want, got)
		})
	}
}

// fakeControlRequestStore is a minimal ControlRequestStore for control-request
// reconciliation tests: GetPending returns the configured pending request for
// the operation, and CompletePending records the operations it was asked to
// complete.
type fakeControlRequestStore struct {
	storage.ControlRequestStore
	pending        map[storage.ControlOperation]*storage.ApplyControlRequest
	completed      []storage.ControlOperation
	failed         []storage.ControlOperation
	failureReasons []string
}

func (s *fakeControlRequestStore) GetPending(_ context.Context, _ int64, op storage.ControlOperation) (*storage.ApplyControlRequest, error) {
	return s.pending[op], nil
}

// CompletePending and FailPending settle only a request that is still pending,
// as the storage update does, so a settlement that finds nothing pending
// records nothing.
func (s *fakeControlRequestStore) CompletePending(_ context.Context, _ int64, op storage.ControlOperation) error {
	if s.pending[op] == nil {
		return nil
	}
	delete(s.pending, op)
	s.completed = append(s.completed, op)
	return nil
}

func (s *fakeControlRequestStore) FailPending(_ context.Context, _ int64, op storage.ControlOperation, reason string) error {
	if s.pending[op] == nil {
		return nil
	}
	delete(s.pending, op)
	s.failed = append(s.failed, op)
	s.failureReasons = append(s.failureReasons, reason)
	return nil
}

// markPendingStoppedRecordingStore records MarkPendingStoppedByApply so a test
// can assert the operator stop reconciliation terminalized the pending siblings.
type markPendingStoppedRecordingStore struct {
	stubApplyOperationStore
	called     bool
	stoppedFor int64
	count      int64
	ops        []*storage.ApplyOperation
}

func (s *markPendingStoppedRecordingStore) ListByApply(_ context.Context, _ int64) ([]*storage.ApplyOperation, error) {
	return s.ops, nil
}

func (s *markPendingStoppedRecordingStore) MarkPendingStoppedByApply(_ context.Context, applyID int64) (int64, error) {
	s.called = true
	s.stoppedFor = applyID
	return s.count, nil
}

// getApplyStore returns a fixed apply from Get so
// completePendingControlRequestsIfApplyResolved can be driven against a chosen
// terminal/non-terminal state.
type getApplyStore struct {
	storage.ApplyStore
	apply *storage.Apply
}

func (s *getApplyStore) Get(_ context.Context, _ int64) (*storage.Apply, error) {
	return s.apply, nil
}

type mockStorageWithControlAndOps struct {
	mockStorage
	applies  storage.ApplyStore
	applyOps storage.ApplyOperationStore
	control  storage.ControlRequestStore
}

func (m *mockStorageWithControlAndOps) Applies() storage.ApplyStore { return m.applies }
func (m *mockStorageWithControlAndOps) ApplyOperations() storage.ApplyOperationStore {
	return m.applyOps
}
func (m *mockStorageWithControlAndOps) ControlRequests() storage.ControlRequestStore {
	return m.control
}

func newStopReconcileTestService(applies storage.ApplyStore, ops storage.ApplyOperationStore, control storage.ControlRequestStore) *Service {
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	return New(&mockStorageWithControlAndOps{applies: applies, applyOps: ops, control: control}, testServerConfig(), nil, logger)
}

// TestStopPendingOperationsForPendingStop verifies the operator terminalizes
// pending siblings only when a stop is actually pending for the apply.
func TestStopPendingOperationsForPendingStop(t *testing.T) {
	apply := &storage.Apply{ID: 7, ApplyIdentifier: "apply-stop", Environment: "staging"}

	t.Run("stops pending siblings when a stop is pending", func(t *testing.T) {
		ops := &markPendingStoppedRecordingStore{count: 2}
		control := &fakeControlRequestStore{pending: map[storage.ControlOperation]*storage.ApplyControlRequest{
			storage.ControlOperationStop: {ApplyID: apply.ID, Operation: storage.ControlOperationStop, Status: storage.ControlRequestPending},
		}}
		svc := newStopReconcileTestService(&getApplyStore{}, ops, control)

		require.NoError(t, svc.stopPendingOperationsForPendingStop(t.Context(), 1, apply))
		assert.True(t, ops.called, "a pending stop must terminalize pending siblings")
		assert.Equal(t, apply.ID, ops.stoppedFor)
	})

	t.Run("no-op when no stop is pending", func(t *testing.T) {
		ops := &markPendingStoppedRecordingStore{}
		control := &fakeControlRequestStore{}
		svc := newStopReconcileTestService(&getApplyStore{}, ops, control)

		require.NoError(t, svc.stopPendingOperationsForPendingStop(t.Context(), 1, apply))
		assert.False(t, ops.called, "without a pending stop, no siblings are stopped")
	})
}

// TestCompletePendingControlRequestsIfApplyResolved verifies the operator
// settles pending stop, start, and cancel requests only once the apply has
// settled terminally, and keeps a pending start and cancel deliverable when the
// terminal state is stopped — a stopped apply remains startable and
// cancellable, so settling either there would consume a command the next drive
// still has to deliver.
//
// A stop also resolves on an apply the rollout projection is holding open once
// it has reached every operation. A stopped operation still holds its target,
// so a stopped rollout can carry a running-family verdict; the stop request is
// what start consults, and leaving it pending there would refuse the very start
// that resumes the stopped operation.
// The single-operation drive settles a recorded outcome while it still owns
// the claim. An unfinished or displaced drive leaves settlement to recovery.
func TestSettledDriveErrorAllowsOperationUpdate(t *testing.T) {
	sentinel := fmt.Errorf("%w: complete start of apply apply-42: storage unavailable", tern.ErrPostTerminalReconcile)
	cancelled, cancel := context.WithCancel(t.Context())
	cancel()
	cases := map[string]struct {
		ctx  context.Context
		err  error
		want bool
	}{
		"a post-terminal reconcile failure settles here":     {ctx: t.Context(), err: sentinel, want: true},
		"a committed grouped failure settles here":           {ctx: t.Context(), err: tern.ErrGroupedResumeFailureCommitted, want: true},
		"a cancelled grouped drive does not":                 {ctx: cancelled, err: tern.ErrGroupedResumeFailureCommitted, want: false},
		"a displaced grouped drive does not":                 {ctx: t.Context(), err: fmt.Errorf("%w: %w", tern.ErrGroupedResumeFailureCommitted, storage.ErrApplyLeaseLost), want: false},
		"an unrelated drive failure does not":                {ctx: t.Context(), err: errors.New("storage unavailable"), want: false},
		"a sentinel wrapping a lost apply lease does not":    {ctx: t.Context(), err: fmt.Errorf("%w: %w", tern.ErrPostTerminalReconcile, storage.ErrApplyLeaseLost), want: false},
		"a sentinel wrapping a presumed-lost lease does not": {ctx: t.Context(), err: fmt.Errorf("%w: %w", tern.ErrPostTerminalReconcile, tern.ErrApplyLeasePresumedLost), want: false},
		"a sentinel wrapping a cancelled context does not":   {ctx: t.Context(), err: fmt.Errorf("%w: %w", tern.ErrPostTerminalReconcile, context.Canceled), want: false},
		"a sentinel on a drive that is stopping does not":    {ctx: cancelled, err: sentinel, want: false},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			assert.Equal(t, tc.want, settledDriveErrorAllowsOperationUpdate(tc.ctx, tc.err))
		})
	}
}

func TestCompletePendingControlRequestsIfApplyResolved(t *testing.T) {
	pendingRequest := func(op storage.ControlOperation) *storage.ApplyControlRequest {
		return &storage.ApplyControlRequest{ApplyID: 9, Operation: op, Status: storage.ControlRequestPending}
	}

	t.Run("completes the stop when the apply is terminal", func(t *testing.T) {
		applies := &getApplyStore{apply: &storage.Apply{ID: 9, ApplyIdentifier: "apply-done", State: state.Apply.Failed}}
		control := &fakeControlRequestStore{pending: map[storage.ControlOperation]*storage.ApplyControlRequest{
			storage.ControlOperationStop: pendingRequest(storage.ControlOperationStop),
		}}
		svc := newStopReconcileTestService(applies, &markPendingStoppedRecordingStore{}, control)

		require.NoError(t, svc.completePendingControlRequestsIfApplyResolved(t.Context(), svc.driverLogger(1), 9))
		require.Len(t, control.completed, 1, "a terminal apply with a pending stop completes the request")
		assert.Equal(t, storage.ControlOperationStop, control.completed[0])
	})

	t.Run("completes the cancel when the apply is terminal", func(t *testing.T) {
		applies := &getApplyStore{apply: &storage.Apply{ID: 9, ApplyIdentifier: "apply-done", State: state.Apply.Cancelled}}
		control := &fakeControlRequestStore{pending: map[storage.ControlOperation]*storage.ApplyControlRequest{
			storage.ControlOperationCancel: pendingRequest(storage.ControlOperationCancel),
		}}
		svc := newStopReconcileTestService(applies, &markPendingStoppedRecordingStore{}, control)

		require.NoError(t, svc.completePendingControlRequestsIfApplyResolved(t.Context(), svc.driverLogger(1), 9))
		require.Len(t, control.completed, 1, "a terminal apply with a pending cancel completes the request")
		assert.Equal(t, storage.ControlOperationCancel, control.completed[0])
	})

	t.Run("records that the schema change outran the cancel", func(t *testing.T) {
		applies := &getApplyStore{apply: &storage.Apply{ID: 9, ApplyIdentifier: "apply-outran", State: state.Apply.Completed}}
		control := &fakeControlRequestStore{pending: map[storage.ControlOperation]*storage.ApplyControlRequest{
			storage.ControlOperationCancel: pendingRequest(storage.ControlOperationCancel),
		}}
		svc := newStopReconcileTestService(applies, &markPendingStoppedRecordingStore{}, control)

		require.NoError(t, svc.completePendingControlRequestsIfApplyResolved(t.Context(), svc.driverLogger(1), 9))
		assert.Empty(t, control.completed, "a cancel the schema change outran did not take effect, so it must not read as completed")
		require.Len(t, control.failed, 1, "the outrun cancel is settled terminally, not left pending")
		assert.Equal(t, storage.ControlOperationCancel, control.failed[0])
		assert.Contains(t, control.failureReasons[0], "the schema change completed before the cancel could take effect",
			"the stored reason is what the operator reads back, so it must say the change is live")
	})

	t.Run("completes the start when the apply completed", func(t *testing.T) {
		applies := &getApplyStore{apply: &storage.Apply{ID: 9, ApplyIdentifier: "apply-done", State: state.Apply.Completed}}
		control := &fakeControlRequestStore{pending: map[storage.ControlOperation]*storage.ApplyControlRequest{
			storage.ControlOperationStart: pendingRequest(storage.ControlOperationStart),
		}}
		svc := newStopReconcileTestService(applies, &markPendingStoppedRecordingStore{}, control)

		require.NoError(t, svc.completePendingControlRequestsIfApplyResolved(t.Context(), svc.driverLogger(1), 9))
		assert.Equal(t, []storage.ControlOperation{storage.ControlOperationStart}, control.completed,
			"the completed apply is the start having taken effect")
		assert.Empty(t, control.failed)
	})

	t.Run("fails the start with the apply's own reason when the apply failed", func(t *testing.T) {
		applies := &getApplyStore{apply: &storage.Apply{ID: 9, ApplyIdentifier: "apply-failed", State: state.Apply.Failed, ErrorMessage: "duplicate entry for key email"}}
		control := &fakeControlRequestStore{pending: map[storage.ControlOperation]*storage.ApplyControlRequest{
			storage.ControlOperationStart: pendingRequest(storage.ControlOperationStart),
		}}
		svc := newStopReconcileTestService(applies, &markPendingStoppedRecordingStore{}, control)

		require.NoError(t, svc.completePendingControlRequestsIfApplyResolved(t.Context(), svc.driverLogger(1), 9))
		assert.Empty(t, control.completed, "a start whose apply failed did not reach the outcome the operator asked for")
		require.Equal(t, []storage.ControlOperation{storage.ControlOperationStart}, control.failed)
		assert.Contains(t, control.failureReasons[0], "duplicate entry for key email")
	})

	t.Run("fails the start naming the state when a cancel settled the apply", func(t *testing.T) {
		applies := &getApplyStore{apply: &storage.Apply{ID: 9, ApplyIdentifier: "apply-cancelled", State: state.Apply.Cancelled}}
		control := &fakeControlRequestStore{pending: map[storage.ControlOperation]*storage.ApplyControlRequest{
			storage.ControlOperationStart: pendingRequest(storage.ControlOperationStart),
		}}
		svc := newStopReconcileTestService(applies, &markPendingStoppedRecordingStore{}, control)

		require.NoError(t, svc.completePendingControlRequestsIfApplyResolved(t.Context(), svc.driverLogger(1), 9))
		require.Equal(t, []storage.ControlOperation{storage.ControlOperationStart}, control.failed)
		assert.Contains(t, control.failureReasons[0], "the schema change reached Cancelled before the start could take effect")
	})

	t.Run("keeps the start and cancel pending when the apply settled stopped", func(t *testing.T) {
		applies := &getApplyStore{apply: &storage.Apply{ID: 9, ApplyIdentifier: "apply-stopped", State: state.Apply.Stopped}}
		control := &fakeControlRequestStore{pending: map[storage.ControlOperation]*storage.ApplyControlRequest{
			storage.ControlOperationStop:   pendingRequest(storage.ControlOperationStop),
			storage.ControlOperationStart:  pendingRequest(storage.ControlOperationStart),
			storage.ControlOperationCancel: pendingRequest(storage.ControlOperationCancel),
		}}
		svc := newStopReconcileTestService(applies, &markPendingStoppedRecordingStore{}, control)

		require.NoError(t, svc.completePendingControlRequestsIfApplyResolved(t.Context(), svc.driverLogger(1), 9))
		assert.Equal(t, []storage.ControlOperation{storage.ControlOperationStop}, control.completed,
			"a stopped apply completes the stop but must keep the start that resumes it and the cancel deliverable")
		assert.Empty(t, control.failed)
	})

	t.Run("leaves both requests pending while an operation the stop has not reached is running", func(t *testing.T) {
		applies := &getApplyStore{apply: &storage.Apply{ID: 9, ApplyIdentifier: "apply-running", State: state.Apply.Running}}
		control := &fakeControlRequestStore{pending: map[storage.ControlOperation]*storage.ApplyControlRequest{
			storage.ControlOperationStop:   pendingRequest(storage.ControlOperationStop),
			storage.ControlOperationCancel: pendingRequest(storage.ControlOperationCancel),
		}}
		ops := &markPendingStoppedRecordingStore{ops: []*storage.ApplyOperation{
			{ID: 1, Deployment: "region-a", State: state.ApplyOperation.Running},
		}}
		svc := newStopReconcileTestService(applies, ops, control)

		require.NoError(t, svc.completePendingControlRequestsIfApplyResolved(t.Context(), svc.driverLogger(1), 9))
		assert.Empty(t, control.completed, "an apply with live work must not complete any control request")
	})

	t.Run("completes only the stop when a held-open apply has stopped every operation", func(t *testing.T) {
		applies := &getApplyStore{apply: &storage.Apply{ID: 9, ApplyIdentifier: "apply-degraded", State: state.Apply.RunningDegraded}}
		control := &fakeControlRequestStore{pending: map[storage.ControlOperation]*storage.ApplyControlRequest{
			storage.ControlOperationStop:   pendingRequest(storage.ControlOperationStop),
			storage.ControlOperationCancel: pendingRequest(storage.ControlOperationCancel),
		}}
		ops := &markPendingStoppedRecordingStore{ops: []*storage.ApplyOperation{
			{ID: 1, Deployment: "region-a", State: state.ApplyOperation.Failed},
			{ID: 2, Deployment: "region-b", State: state.ApplyOperation.Stopped},
		}}
		svc := newStopReconcileTestService(applies, ops, control)

		require.NoError(t, svc.completePendingControlRequestsIfApplyResolved(t.Context(), svc.driverLogger(1), 9))
		require.Len(t, control.completed, 1, "the stop landed on every operation, so its request completes; the cancel is still deliverable")
		assert.Equal(t, storage.ControlOperationStop, control.completed[0])
	})

	// SchemaBot's stop for an ended operation is the mark the ended-operation
	// settle selects on, and the settle answers it once the apply is failed.
	// The drive tail that reaches it first leaves it pending, so the apply
	// held open behind the failure still settles.
	t.Run("leaves SchemaBot's stop for an ended operation to the settle", func(t *testing.T) {
		applies := &getApplyStore{apply: &storage.Apply{ID: 9, ApplyIdentifier: "apply-degraded", State: state.Apply.RunningDegraded}}
		stop := pendingRequest(storage.ControlOperationStop)
		stop.RequestedBy = storage.EndedOperationStopCaller
		control := &fakeControlRequestStore{pending: map[storage.ControlOperation]*storage.ApplyControlRequest{
			storage.ControlOperationStop: stop,
		}}
		ops := &markPendingStoppedRecordingStore{ops: []*storage.ApplyOperation{
			{ID: 1, Deployment: "region-a", State: state.ApplyOperation.Failed},
			{ID: 2, Deployment: "region-a", State: state.ApplyOperation.Stopped},
		}}
		svc := newStopReconcileTestService(applies, ops, control)

		require.NoError(t, svc.completePendingControlRequestsIfApplyResolved(t.Context(), svc.driverLogger(1), 9))
		assert.Empty(t, control.completed, "the settle answers SchemaBot's stop once the apply is failed")
		assert.Empty(t, control.failed)
	})

	t.Run("fails a pending cutover when a cancel settled the apply", func(t *testing.T) {
		applies := &getApplyStore{apply: &storage.Apply{ID: 9, ApplyIdentifier: "apply-cancelled", State: state.Apply.Cancelled}}
		control := &fakeControlRequestStore{pending: map[storage.ControlOperation]*storage.ApplyControlRequest{
			storage.ControlOperationCutover: pendingRequest(storage.ControlOperationCutover),
		}}
		svc := newStopReconcileTestService(applies, &markPendingStoppedRecordingStore{}, control)

		require.NoError(t, svc.completePendingControlRequestsIfApplyResolved(t.Context(), svc.driverLogger(1), 9))
		assert.Empty(t, control.completed, "a cancelled apply never cut over, so the cutover must not read as completed")
		require.Equal(t, []storage.ControlOperation{storage.ControlOperationCutover}, control.failed)
		assert.Equal(t, "cutover request was not applied because apply is cancelled", control.failureReasons[0])
	})

	t.Run("completes a pending cutover when the apply cut over", func(t *testing.T) {
		applies := &getApplyStore{apply: &storage.Apply{ID: 9, ApplyIdentifier: "apply-done", State: state.Apply.Completed}}
		control := &fakeControlRequestStore{pending: map[storage.ControlOperation]*storage.ApplyControlRequest{
			storage.ControlOperationCutover: pendingRequest(storage.ControlOperationCutover),
		}}
		svc := newStopReconcileTestService(applies, &markPendingStoppedRecordingStore{}, control)

		require.NoError(t, svc.completePendingControlRequestsIfApplyResolved(t.Context(), svc.driverLogger(1), 9))
		assert.Equal(t, []storage.ControlOperation{storage.ControlOperationCutover}, control.completed)
		assert.Empty(t, control.failed)
	})

	t.Run("fails the cutover a held-open apply's stop superseded", func(t *testing.T) {
		applies := &getApplyStore{apply: &storage.Apply{ID: 9, ApplyIdentifier: "apply-degraded", State: state.Apply.RunningDegraded}}
		control := &fakeControlRequestStore{pending: map[storage.ControlOperation]*storage.ApplyControlRequest{
			storage.ControlOperationStop:    pendingRequest(storage.ControlOperationStop),
			storage.ControlOperationCutover: pendingRequest(storage.ControlOperationCutover),
		}}
		ops := &markPendingStoppedRecordingStore{ops: []*storage.ApplyOperation{
			{ID: 1, Deployment: "region-a", State: state.ApplyOperation.Stopped},
			{ID: 2, Deployment: "region-b", State: state.ApplyOperation.Stopped},
		}}
		svc := newStopReconcileTestService(applies, ops, control)

		require.NoError(t, svc.completePendingControlRequestsIfApplyResolved(t.Context(), svc.driverLogger(1), 9))
		assert.Equal(t, []storage.ControlOperation{storage.ControlOperationStop}, control.completed)
		require.Equal(t, []storage.ControlOperation{storage.ControlOperationCutover}, control.failed,
			"a cutover queued before the stop must not fire when a later start resumes the copy")
		assert.Contains(t, control.failureReasons[0], "superseded by stop")
	})

	// A revert or skip-revert whose in-drive answer did not land is answered
	// here by the outcome the apply reached, the same answer the drive would
	// have given, rather than left pending for the reaper to re-list forever.
	for _, tc := range []struct {
		op            storage.ControlOperation
		applyState    string
		wantCompleted []storage.ControlOperation
		wantFailed    []storage.ControlOperation
		wantReason    string
	}{
		{op: storage.ControlOperationRevert, applyState: state.Apply.Reverted,
			wantCompleted: []storage.ControlOperation{storage.ControlOperationRevert}},
		{op: storage.ControlOperationRevert, applyState: state.Apply.Completed,
			wantFailed: []storage.ControlOperation{storage.ControlOperationRevert},
			wantReason: "the schema change completed before the revert could take effect; the change is live on the target"},
		{op: storage.ControlOperationSkipRevert, applyState: state.Apply.Completed,
			wantCompleted: []storage.ControlOperation{storage.ControlOperationSkipRevert}},
		{op: storage.ControlOperationSkipRevert, applyState: state.Apply.Reverted,
			wantFailed: []storage.ControlOperation{storage.ControlOperationSkipRevert},
			wantReason: "the schema change reached Reverted before the skip-revert could take effect"},
	} {
		t.Run(fmt.Sprintf("settles a pending %s on a %s apply by its outcome", tc.op, tc.applyState), func(t *testing.T) {
			applies := &getApplyStore{apply: &storage.Apply{ID: 9, ApplyIdentifier: "apply-done", State: tc.applyState}}
			control := &fakeControlRequestStore{pending: map[storage.ControlOperation]*storage.ApplyControlRequest{
				tc.op: pendingRequest(tc.op),
			}}
			svc := newStopReconcileTestService(applies, &markPendingStoppedRecordingStore{}, control)

			require.NoError(t, svc.completePendingControlRequestsIfApplyResolved(t.Context(), svc.driverLogger(1), 9))
			assert.Equal(t, tc.wantCompleted, control.completed)
			assert.Equal(t, tc.wantFailed, control.failed)
			if tc.wantReason != "" {
				assert.Equal(t, []string{tc.wantReason}, control.failureReasons)
			}
		})
	}

	t.Run("no-op when nothing is pending", func(t *testing.T) {
		applies := &getApplyStore{apply: &storage.Apply{ID: 9, ApplyIdentifier: "apply-done", State: state.Apply.Failed}}
		control := &fakeControlRequestStore{}
		svc := newStopReconcileTestService(applies, &markPendingStoppedRecordingStore{}, control)

		require.NoError(t, svc.completePendingControlRequestsIfApplyResolved(t.Context(), svc.driverLogger(1), 9))
		assert.Empty(t, control.completed, "no pending requests means nothing to complete")
	})
}

// TestUpdateApplyStateFromOperations_StartReopensStoppedRollout covers an
// operator starting a stopped multi-operation rollout: the start claim moves one
// stopped operation to resuming, so the operation rows derive an active rollout
// again over a parent that still reads stopped. The pending start is what makes
// that reopen legitimate. Without one, a stopped parent never drifts back to an
// active state.
func TestUpdateApplyStateFromOperations_StartReopensStoppedRollout(t *testing.T) {
	startedAt := time.Now().Add(-time.Minute)
	ops := []*storage.ApplyOperation{
		{ID: 1, OperationKey: "orders-001/step-1", State: state.ApplyOperation.Resuming, StartedAt: &startedAt},
		{ID: 2, OperationKey: "orders-002/step-1", State: state.ApplyOperation.Stopped},
	}
	stoppedApply := func() *storage.Apply {
		return &storage.Apply{ID: 3, ApplyIdentifier: "apply-stopped-rollout", State: state.Apply.Stopped, StartedAt: &startedAt, Environment: "staging"}
	}

	t.Run("a pending start reopens the stopped parent", func(t *testing.T) {
		applyStore := &recordingApplyStore{swapped: true}
		control := &fakeControlRequestStore{pending: map[storage.ControlOperation]*storage.ApplyControlRequest{
			storage.ControlOperationStart: {ApplyID: 3, Operation: storage.ControlOperationStart, Status: storage.ControlRequestPending},
		}}
		svc := newStopReconcileTestService(applyStore, &listingApplyOperationStore{ops: ops}, control)

		_, err := svc.updateApplyStateFromOperations(t.Context(), 1, stoppedApply(), allowLeaseScopedFailedReopen)
		require.NoError(t, err)
		require.NotNil(t, applyStore.updated, "the resumed rollout must move the parent out of stopped")
		assert.Equal(t, state.Apply.Stopped, applyStore.expectedState, "the reopen compare-and-swaps on the stopped state read before deriving")
		assert.False(t, state.IsTerminalApplyState(applyStore.updated.State), "the parent reads active while its operations resume, got %q", applyStore.updated.State)
	})

	t.Run("without a pending start the stopped parent is not reopened", func(t *testing.T) {
		applyStore := &recordingApplyStore{swapped: true}
		svc := newStopReconcileTestService(applyStore, &listingApplyOperationStore{ops: ops}, &fakeControlRequestStore{})

		_, err := svc.updateApplyStateFromOperations(t.Context(), 1, stoppedApply(), allowLeaseScopedFailedReopen)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "child operations derive non-terminal state")
		assert.Nil(t, applyStore.updated, "a stopped parent with no start must keep its stored state")
	})
}

// An operator cancels a stopped two-target rollout. The cancel drive claims
// each stopped operation in turn, moving it to resuming only so no peer
// re-leases it, then settles it cancelled. A cancel resumes nothing, so the
// parent reads stopped through every step and then cancelled, never moving
// stopped → resuming → stopped, where each return to stopped would read as a
// new terminal transition and post a Stopped summary in the middle of the
// cancel. A start pending beside the cancel does not change that: the drive
// delivers the cancel first.
func TestUpdateApplyStateFromOperations_CancelHoldsStoppedRolloutStopped(t *testing.T) {
	startedAt := time.Now().Add(-time.Minute)
	stoppedApply := func() *storage.Apply {
		return &storage.Apply{ID: 3, ApplyIdentifier: "apply-stopped-rollout", State: state.Apply.Stopped, StartedAt: &startedAt, Environment: "staging"}
	}
	operations := func(first, second string) []*storage.ApplyOperation {
		return []*storage.ApplyOperation{
			{ID: 1, OperationKey: "orders-001/step-1", State: first, StartedAt: &startedAt},
			{ID: 2, OperationKey: "orders-002/step-1", State: second, StartedAt: &startedAt},
		}
	}
	steps := []struct {
		name       string
		ops        []*storage.ApplyOperation
		wantUpdate string
	}{
		{name: "first target claimed for the cancel", ops: operations(state.ApplyOperation.Resuming, state.ApplyOperation.Stopped)},
		{name: "first target cancelled", ops: operations(state.ApplyOperation.Cancelled, state.ApplyOperation.Stopped)},
		{name: "second target claimed for the cancel", ops: operations(state.ApplyOperation.Cancelled, state.ApplyOperation.Resuming)},
		{name: "every target cancelled", ops: operations(state.ApplyOperation.Cancelled, state.ApplyOperation.Cancelled), wantUpdate: state.Apply.Cancelled},
	}
	for _, pending := range []struct {
		name     string
		requests []storage.ControlOperation
	}{
		{name: "cancel pending", requests: []storage.ControlOperation{storage.ControlOperationCancel}},
		{name: "start and cancel pending", requests: []storage.ControlOperation{storage.ControlOperationStart, storage.ControlOperationCancel}},
	} {
		t.Run(pending.name, func(t *testing.T) {
			for _, step := range steps {
				t.Run(step.name, func(t *testing.T) {
					requests := map[storage.ControlOperation]*storage.ApplyControlRequest{}
					for _, operation := range pending.requests {
						requests[operation] = &storage.ApplyControlRequest{ApplyID: 3, Operation: operation, Status: storage.ControlRequestPending}
					}
					applyStore := &recordingApplyStore{swapped: true}
					svc := newStopReconcileTestService(applyStore, &listingApplyOperationStore{ops: step.ops}, &fakeControlRequestStore{pending: requests})

					_, err := svc.updateApplyStateFromOperations(t.Context(), 1, stoppedApply(), allowLeaseScopedFailedReopen)
					require.NoError(t, err)
					if step.wantUpdate == "" {
						assert.Nil(t, applyStore.updated, "the parent stays stopped while the cancel is delivered")
						return
					}
					require.NotNil(t, applyStore.updated, "the settled cancel moves the parent")
					assert.Equal(t, step.wantUpdate, applyStore.updated.State)
				})
			}
		})
	}
}

// TestUpdateApplyStateFromOperations_StaleWriteSkipped verifies that when the
// compare-and-swap misses — another drive advanced the apply between the
// operator's read and write — the operator skips quietly rather than erroring or
// reviving a stale projection.
func TestUpdateApplyStateFromOperations_StaleWriteSkipped(t *testing.T) {
	ops := []*storage.ApplyOperation{
		{ID: 1, State: state.ApplyOperation.Failed},
		{ID: 2, State: state.ApplyOperation.Pending},
	}
	applyStore := &recordingApplyStore{swapped: false}
	svc := newOperatorStateTestService(&listingApplyOperationStore{ops: ops}, applyStore)

	apply := &storage.Apply{
		ID:              3,
		ApplyIdentifier: "apply-projection",
		State:           state.Apply.Pending,
		Environment:     "staging",
	}

	_, err := svc.updateApplyStateFromOperations(t.Context(), 1, apply, allowLeaseScopedFailedReopen)
	require.NoError(t, err)
	assert.Equal(t, state.Apply.Pending, applyStore.expectedState, "the write must compare-and-swap on the state read before deriving")
	assert.Nil(t, applyStore.updated, "a CAS miss must not record a persisted projection")
}

// casApplyStore models the applies row as a compare-and-swap against a single
// durable state. Get returns the durable state so a reload observes writes made
// by an earlier UpdateDerivedState, and UpdateDerivedState only swaps when the
// caller's expected state matches the durable state — exactly like the SQL CAS.
type casApplyStore struct {
	storage.ApplyStore
	mu       sync.Mutex
	template storage.Apply
	state    string
}

func (s *casApplyStore) Get(context.Context, int64) (*storage.Apply, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	a := s.template
	a.State = s.state
	return &a, nil
}

func (s *casApplyStore) UpdateDerivedState(_ context.Context, _ int64, expectedState, newState, _ string, _, _ *time.Time) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.state != expectedState {
		return false, nil
	}
	s.state = newState
	return true, nil
}

func (s *casApplyStore) currentState() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.state
}

// recoverOperationStore backs the single claimed operation through the recover
// flow: Get/ListByApply return the live row and MarkFailed transitions it.
type recoverOperationStore struct {
	stubApplyOperationStore
	mu sync.Mutex
	op *storage.ApplyOperation
}

func (s *recoverOperationStore) Get(context.Context, int64) (*storage.ApplyOperation, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	op := *s.op
	return &op, nil
}

func (s *recoverOperationStore) ListByApply(context.Context, int64) ([]*storage.ApplyOperation, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	op := *s.op
	return []*storage.ApplyOperation{&op}, nil
}

func (s *recoverOperationStore) MarkFailed(_ context.Context, _ int64, errMsg string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.op.State = state.ApplyOperation.Failed
	s.op.ErrorMessage = errMsg
	return nil
}

func (s *recoverOperationStore) MarkCompleted(_ context.Context, _ int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.op.State = state.ApplyOperation.Completed
	return nil
}

func (s *recoverOperationStore) Heartbeat(context.Context, int64) error { return nil }

// recoverTestStorage wires the stores the recover flow touches, including the
// plan lookup the routing tern client requires to build. tasks is nil unless a
// test needs the operation's own task rows to be readable after the drive.
type recoverTestStorage struct {
	mockStorage
	applies storage.ApplyStore
	ops     storage.ApplyOperationStore
	control storage.ControlRequestStore
	tasks   storage.TaskStore
}

func (s *recoverTestStorage) Applies() storage.ApplyStore                  { return s.applies }
func (s *recoverTestStorage) ApplyOperations() storage.ApplyOperationStore { return s.ops }
func (s *recoverTestStorage) Tasks() storage.TaskStore                     { return s.tasks }
func (s *recoverTestStorage) Plans() storage.PlanStore                     { return &staticPlanStore{} }
func (s *recoverTestStorage) ControlRequests() storage.ControlRequestStore { return s.control }

// When a multi-deployment operation has no tasks, the recover flow fails it
// closed. By the time it fails, the pre-drive projection has already moved the
// durable parent apply from pending to running, so the failure projection must
// compare-and-swap against the reloaded running state — not the stale pending
// apply it started the drive with — or the parent is stranded running.
func TestRecoverMultiApplyOperation_FailsTaskLessOperationAgainstReloadedParent(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))

	applyStore := &casApplyStore{
		template: storage.Apply{
			ID:              7,
			ApplyIdentifier: "apply-multi-op-recover",
			Database:        "testdb",
			DatabaseType:    storage.DatabaseTypeMySQL,
			Environment:     "staging",
		},
		state: state.Apply.Pending,
	}
	opStore := &recoverOperationStore{op: &storage.ApplyOperation{
		ID:         42,
		ApplyID:    7,
		Deployment: "west",
		State:      state.ApplyOperation.Running,
	}}
	deploymentClient := &mockTernClient{resumeErr: tern.ErrNoTasksForApplyOperation}

	svc := New(
		&recoverTestStorage{applies: applyStore, ops: opStore, control: &fakeControlRequestStore{}},
		testServerConfig(),
		map[string]tern.Client{"west/staging": deploymentClient},
		logger,
	)

	svc.recoverMultiApplyOperation(t.Context(), 1, &storage.ApplyOperation{
		ID:         42,
		ApplyID:    7,
		Deployment: "west",
		State:      state.ApplyOperation.Running,
	}, storage.OperationLease{})

	assert.Equal(t, state.Apply.Failed, applyStore.currentState(),
		"the parent apply must be failed after the task-less operation is terminalized against the reloaded running state")
	assert.Equal(t, state.ApplyOperation.Failed, opStore.op.State,
		"the task-less operation row must be marked failed")
}

// When a multi-deployment operation's sequential drive finds one of its task
// rows gone, the rows that remain would derive a verdict the vanished task never
// earned: here the surviving task is completed, so deriving from it alone would
// mark the operation completed with one table's DDL never run. The recover flow
// must leave the operation row as found — running and claimable — and must not
// touch the parent projection, so the apply stays visible as stuck rather than
// settling to a false terminal state.
func TestRecoverMultiApplyOperation_MissingTaskRowLeavesOperationUnprojected(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))

	applyStore := &casApplyStore{
		template: storage.Apply{
			ID:              7,
			ApplyIdentifier: "apply-multi-op-missing-task",
			Database:        "testdb",
			DatabaseType:    storage.DatabaseTypeMySQL,
			Environment:     "staging",
		},
		state: state.Apply.Running,
	}
	opStore := &recoverOperationStore{op: &storage.ApplyOperation{
		ID:         42,
		ApplyID:    7,
		Deployment: "west",
		State:      state.ApplyOperation.Running,
	}}
	survivingTasks := &stubTaskStore{tasks: []*storage.Task{
		{ID: 1, ApplyID: 7, TaskIdentifier: "task-1", State: state.Task.Completed},
	}}
	deploymentClient := &mockTernClient{resumeErr: tern.ErrApplyTaskRowMissing}

	svc := New(
		&recoverTestStorage{applies: applyStore, ops: opStore, control: &fakeControlRequestStore{}, tasks: survivingTasks},
		testServerConfig(),
		map[string]tern.Client{"west/staging": deploymentClient},
		logger,
	)

	svc.recoverMultiApplyOperation(t.Context(), 1, &storage.ApplyOperation{
		ID:         42,
		ApplyID:    7,
		Deployment: "west",
		State:      state.ApplyOperation.Running,
	}, storage.OperationLease{})

	assert.Equal(t, state.ApplyOperation.Running, opStore.op.State,
		"the operation row must stay running and claimable; its surviving completed task must not be projected as the operation's verdict")
	assert.Equal(t, state.Apply.Running, applyStore.currentState(),
		"the parent apply must stay running; a vanished task row settles nothing")
}

// A multi-operation drive's first table failed permanently and storage refused
// the write cancelling the table queued behind it, so the drive exited with a
// task set that is only partly settled: one task failed, one still pending.
// Deriving the operation from that set would terminalize it failed over the
// pending task, and a terminal operation gets no next claim to cancel it. The
// recover flow must leave the operation row as found — running and claimable —
// and must not touch the parent projection, so the next claim reads every task
// as stored and settles the operation.
func TestRecoverMultiApplyOperation_RefusedTaskVerdictLeavesOperationUnprojected(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))

	applyStore := &casApplyStore{
		template: storage.Apply{
			ID:              7,
			ApplyIdentifier: "apply-multi-op-refused-verdict",
			Database:        "testdb",
			DatabaseType:    storage.DatabaseTypeMySQL,
			Environment:     "staging",
		},
		state: state.Apply.Running,
	}
	opStore := &recoverOperationStore{op: &storage.ApplyOperation{
		ID:         42,
		ApplyID:    7,
		Deployment: "west",
		State:      state.ApplyOperation.Running,
	}}
	partlySettledTasks := &stubTaskStore{tasks: []*storage.Task{
		{ID: 1, ApplyID: 7, TaskIdentifier: "task-1", State: state.Task.Failed, ErrorMessage: "engine refused the statement"},
		{ID: 2, ApplyID: 7, TaskIdentifier: "task-2", State: state.Task.Pending},
	}}
	deploymentClient := &mockTernClient{resumeErr: fmt.Errorf("%w: record cancelled task verdicts for apply apply-multi-op-refused-verdict (database testdb): storage unavailable", tern.ErrTaskVerdictRefused)}

	svc := New(
		&recoverTestStorage{applies: applyStore, ops: opStore, control: &fakeControlRequestStore{}, tasks: partlySettledTasks},
		testServerConfig(),
		map[string]tern.Client{"west/staging": deploymentClient},
		logger,
	)

	outcome := svc.recoverMultiApplyOperation(t.Context(), 1, &storage.ApplyOperation{
		ID:         42,
		ApplyID:    7,
		Deployment: "west",
		State:      state.ApplyOperation.Running,
	}, storage.OperationLease{})

	assert.Equal(t, claimSpent, outcome,
		"a refused verdict settles nothing, so the driver waits for its next wake rather than re-running the ladder against the same refusal")
	assert.Equal(t, state.ApplyOperation.Running, opStore.op.State,
		"the operation row must stay running and claimable; its stored failure must not be projected over the task whose cancellation never landed")
	assert.Equal(t, state.Apply.Running, applyStore.currentState(),
		"the parent apply must stay running; a partly settled task set settles nothing")
}

// cutoverOpStore backs the cutover claim path: FindNextApplyOperationCutover
// hands back the barrier-parked operation whose turn it is, ListByApply reports a
// genuine multi-operation set (so the operation-lease-only drive is valid), and
// MarkFailed terminalizes the claimed row.
type cutoverOpStore struct {
	stubApplyOperationStore
	mu      sync.Mutex
	op      *storage.ApplyOperation
	sibling *storage.ApplyOperation
	claimed bool
}

func (s *cutoverOpStore) FindNextApplyOperationCutover(context.Context, string) (*storage.ApplyOperation, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.claimed = true
	op := *s.op
	return &op, nil
}

func (s *cutoverOpStore) Get(context.Context, int64) (*storage.ApplyOperation, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	op := *s.op
	return &op, nil
}

func (s *cutoverOpStore) ListByApply(context.Context, int64) ([]*storage.ApplyOperation, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	op := *s.op
	sibling := *s.sibling
	return []*storage.ApplyOperation{&op, &sibling}, nil
}

func (s *cutoverOpStore) MarkFailed(_ context.Context, _ int64, errMsg string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.op.State = state.ApplyOperation.Failed
	s.op.ErrorMessage = errMsg
	return nil
}

func (s *cutoverOpStore) Heartbeat(context.Context, int64) error { return nil }

// A cutover drive holds an operation lease like any other and hands it back as
// it returns, so the double has to record the clear rather than inherit a nil
// store method.
func (s *cutoverOpStore) ReleaseFinishedClaim(_ context.Context, lease storage.OperationLease) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.op.LeaseToken != lease.Token || !state.IsTerminalApplyState(s.op.State) {
		return false, nil
	}
	s.op.LeaseOwner = ""
	s.op.LeaseToken = ""
	return true, nil
}

// The cutover claim path drives a barrier-parked operation through its swap via
// ResumeApplyOperationCutover, not the copy-phase ResumeApplyOperation, and only
// when the claimed operation belongs to a genuine multi-operation apply so the
// operation-lease-only drive (with parent-write suppression) is valid.
func TestRecoverApplyOperationCutover_RoutesThroughCutoverDrive(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))

	applyStore := &casApplyStore{
		template: storage.Apply{
			ID:              7,
			ApplyIdentifier: "apply-cutover",
			Database:        "testdb",
			DatabaseType:    storage.DatabaseTypeMySQL,
			Environment:     "staging",
		},
		state: state.Apply.Running,
	}
	opStore := &cutoverOpStore{
		op: &storage.ApplyOperation{
			ID:         42,
			ApplyID:    7,
			Deployment: "west",
			State:      state.ApplyOperation.CuttingOver,
			LeaseOwner: "driver-1",
			LeaseToken: "token-1",
		},
		sibling: &storage.ApplyOperation{
			ID:         41,
			ApplyID:    7,
			Deployment: "east",
			State:      state.ApplyOperation.Completed,
		},
	}
	// Fail closed on no tasks so the drive short-circuits to the task-less
	// terminalization; the routing assertion only needs the cutover entrypoint to
	// have been called.
	deploymentClient := &mockTernClient{resumeErr: tern.ErrNoTasksForApplyOperation}

	svc := New(
		&recoverTestStorage{applies: applyStore, ops: opStore, control: &fakeControlRequestStore{}},
		testServerConfig(),
		map[string]tern.Client{"west/staging": deploymentClient},
		logger,
	)

	consumed := svc.recoverApplyOperationCutover(t.Context(), 1, "driver-1")

	assert.Equal(t, claimSpent, consumed, "claiming a parked cutover must consume the tick, and a task-less failure must not re-run the ladder")
	assert.True(t, opStore.claimed, "the cutover claim predicate must be queried")
	deploymentClient.resumeMu.Lock()
	cutoverID := deploymentClient.resumeCutoverOperationID
	copyID := deploymentClient.resumeOperationID
	deploymentClient.resumeMu.Unlock()
	assert.Equal(t, int64(42), cutoverID, "the operation must be driven through the cutover entrypoint")
	assert.Equal(t, int64(0), copyID, "the cutover claim must not route through the copy-phase entrypoint")
	assert.Equal(t, state.ApplyOperation.Failed, opStore.op.State,
		"the task-less cutover operation must be terminalized failed")
	// A cutover drive holds an operation lease exactly as a copy drive does, and
	// expiry reads that lease alone, so leaving it behind would defer the apply's
	// expiry for a staleness window over a drive that has already ended.
	assert.Empty(t, opStore.op.LeaseToken,
		"a cutover drive that ended must hand its operation lease back")
}

// A claimed cutover operation that is not part of a multi-operation apply must
// not be driven: the operation-lease-only path (and its parent-write
// suppression) is only correct for a genuine fan-out, so a single-operation set
// fails closed without calling any resume entrypoint.
func TestRecoverApplyOperationCutover_RejectsSingleOperationSet(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))

	applyStore := &casApplyStore{
		template: storage.Apply{ID: 7, ApplyIdentifier: "apply-cutover-single", Database: "testdb", DatabaseType: storage.DatabaseTypeMySQL, Environment: "staging"},
		state:    state.Apply.Running,
	}
	opStore := &recoverOperationStore{op: &storage.ApplyOperation{
		ID:         42,
		ApplyID:    7,
		Deployment: "west",
		State:      state.ApplyOperation.CuttingOver,
		LeaseOwner: "driver-1",
		LeaseToken: "token-1",
	}}
	deploymentClient := &mockTernClient{}

	svc := New(
		&recoverTestStorage{applies: applyStore, ops: &singleCutoverOpStore{recoverOperationStore: opStore}},
		testServerConfig(),
		map[string]tern.Client{"west/staging": deploymentClient},
		logger,
	)

	consumed := svc.recoverApplyOperationCutover(t.Context(), 1, "driver-1")

	assert.Equal(t, claimSpent, consumed, "claiming any operation consumes the tick even when it is rejected")
	deploymentClient.resumeMu.Lock()
	cutoverID := deploymentClient.resumeCutoverOperationID
	copyID := deploymentClient.resumeOperationID
	deploymentClient.resumeMu.Unlock()
	assert.Equal(t, int64(0), cutoverID, "a single-operation set must not be driven through cutover")
	assert.Equal(t, int64(0), copyID, "a single-operation set must not be driven through copy")
}

// singleCutoverOpStore exposes a recoverOperationStore (single-operation
// ListByApply) through the cutover claim predicate.
type singleCutoverOpStore struct {
	*recoverOperationStore
}

func (s *singleCutoverOpStore) FindNextApplyOperationCutover(context.Context, string) (*storage.ApplyOperation, error) {
	op := *s.op
	return &op, nil
}

// panickingResumeClient simulates an engine whose resume path hits a code or
// data fault (for example malformed stored metadata) and panics mid-drive.
type panickingResumeClient struct {
	mockTernClient
	panicValue string
}

func (c *panickingResumeClient) ResumeApply(context.Context, *storage.Apply) error {
	panic(c.panicValue)
}

func (c *panickingResumeClient) ResumeApplyOperation(context.Context, *storage.Apply, int64) error {
	panic(c.panicValue)
}

// recordingTaskStore serves a fixed task set and records state writes, so tests
// can assert what the panic containment persisted.
type recordingTaskStore struct {
	storage.TaskStore
	tasks   []*storage.Task
	updated []*storage.Task
}

func (s *recordingTaskStore) GetByApplyID(_ context.Context, applyID int64) ([]*storage.Task, error) {
	tasks := make([]*storage.Task, 0, len(s.tasks))
	for _, task := range s.tasks {
		if task.ApplyID == applyID {
			tasks = append(tasks, task)
		}
	}
	return tasks, nil
}

func (s *recordingTaskStore) GetByApplyOperationID(_ context.Context, applyOperationID int64) ([]*storage.Task, error) {
	tasks := make([]*storage.Task, 0, len(s.tasks))
	for _, task := range s.tasks {
		if task.ApplyOperationID != nil && *task.ApplyOperationID == applyOperationID {
			tasks = append(tasks, task)
		}
	}
	return tasks, nil
}

func (s *recordingTaskStore) Update(_ context.Context, task *storage.Task) error {
	s.updated = append(s.updated, task)
	return nil
}

// panicContainmentApplyStore serves a single apply row and records the
// terminal write the panic containment path performs.
type panicContainmentApplyStore struct {
	storage.ApplyStore
	apply        *storage.Apply
	updateCalled bool
}

func (s *panicContainmentApplyStore) Get(context.Context, int64) (*storage.Apply, error) {
	if s.apply == nil {
		return nil, nil
	}
	fresh := *s.apply
	return &fresh, nil
}

func (s *panicContainmentApplyStore) Update(_ context.Context, apply *storage.Apply) error {
	s.updateCalled = true
	s.apply = apply
	return nil
}

// staticOperationLookupStore serves one operation row for routing lookups.
type staticOperationLookupStore struct {
	stubApplyOperationStore
	op *storage.ApplyOperation
}

func (s *staticOperationLookupStore) Get(context.Context, int64) (*storage.ApplyOperation, error) {
	return s.op, nil
}

// A panic inside the engine drive must be contained to the claimed apply: the
// resume call returns an error instead of crashing the driver, the apply is
// marked failed (permanent) so recovery does not re-claim the poisoned row and
// panic again, and the apply's tasks are failed so dependent state can settle.
// The containment write persists the reloaded row, so a field a peer wrote
// between the claim and the panic survives instead of being clobbered by the
// claim-time snapshot.
func TestResumeClaimedApply_DrivePanicFailsApply(t *testing.T) {
	client := &panickingResumeClient{panicValue: "corrupt engine metadata"}
	apply := &storage.Apply{
		ID:              42,
		ApplyIdentifier: "apply-42",
		Database:        "appdb",
		Deployment:      "east",
		Environment:     "staging",
		State:           state.Apply.Running,
		LeaseOwner:      "driver-0",
		LeaseToken:      "lease-token",
	}
	applyStore := &panicContainmentApplyStore{apply: apply}
	taskStore := &recordingTaskStore{tasks: []*storage.Task{
		{ID: 9, ApplyID: 42, State: state.Task.Running},
	}}
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	svc := New(&mockStorageWithApplyStores{
		plans:   &staticPlanStore{},
		applies: applyStore,
		tasks:   taskStore,
	}, &ServerConfig{}, map[string]tern.Client{
		"east/staging": client,
	}, logger)

	ctx := storage.WithApplyLease(t.Context(), apply.Lease())
	// The drive holds the claim-time snapshot while a peer writes the stored
	// row (a skip-revert dispatch) before the panic is contained.
	claimed := *apply
	peerWrite := time.Now()
	apply.RevertSkippedAt = &peerWrite

	var resumed bool
	var err error
	require.NotPanics(t, func() {
		resumed, err = svc.resumeClaimedApply(ctx, 0, &claimed, 0, "")
	})

	require.Error(t, err)
	var drivePanic *panicsafe.Error
	require.ErrorAs(t, err, &drivePanic, "a contained drive panic must surface as a panicsafe error")
	assert.Equal(t, "corrupt engine metadata", drivePanic.Value)
	assert.False(t, resumed)

	require.True(t, applyStore.updateCalled, "the apply row must be written to its failed state")
	written := applyStore.apply
	assert.True(t, state.IsState(written.State, state.Apply.Failed),
		"the apply must be failed (permanent), not failed_retryable, so it is not re-claimed and re-panicked")
	assert.Contains(t, written.ErrorMessage, "corrupt engine metadata")
	require.NotNil(t, written.CompletedAt)
	require.NotNil(t, written.RevertSkippedAt,
		"a peer update stored between the claim and the panic must survive the containment write")

	require.Len(t, taskStore.updated, 1, "the in-flight task must be settled")
	assert.True(t, state.IsState(taskStore.updated[0].State, state.Task.Failed))
	assert.Contains(t, taskStore.updated[0].ErrorMessage, "corrupt engine metadata")
}

// snapshotTaskStore stores task rows the way storage does: a read returns a
// copy, and a row changes only when its write succeeds. refuse names the tasks
// whose writes fail with refuseErr.
type snapshotTaskStore struct {
	storage.TaskStore
	rows      map[int64]storage.Task
	refuse    map[int64]bool
	refuseErr error
}

func (s *snapshotTaskStore) GetByApplyID(_ context.Context, applyID int64) ([]*storage.Task, error) {
	var tasks []*storage.Task
	for _, id := range slices.Sorted(maps.Keys(s.rows)) {
		if row := s.rows[id]; row.ApplyID == applyID {
			tasks = append(tasks, &row)
		}
	}
	return tasks, nil
}

func (s *snapshotTaskStore) Update(_ context.Context, task *storage.Task) error {
	if s.refuse[task.ID] {
		return s.refuseErr
	}
	s.rows[task.ID] = *task
	return nil
}

// A drive panic is contained while storage refuses one task's failed verdict.
// The apply is still failed: an apply left active would be claimed again and
// resumed through the engine, feeding the input that panicked straight back.
// The refused task keeps its stored running state until the stranded
// active-task reaper settles it under the failed apply.
func TestResumeClaimedApply_DrivePanicWithRefusedTaskVerdictStillFailsApply(t *testing.T) {
	client := &panickingResumeClient{panicValue: "corrupt engine metadata"}
	apply := &storage.Apply{
		ID:              42,
		ApplyIdentifier: "apply-42",
		Database:        "appdb",
		Deployment:      "east",
		Environment:     "staging",
		State:           state.Apply.Running,
		LeaseOwner:      "driver-0",
		LeaseToken:      "lease-token",
	}
	applyStore := &panicContainmentApplyStore{apply: apply}
	taskStore := &snapshotTaskStore{
		rows: map[int64]storage.Task{
			9:  {ID: 9, ApplyID: 42, TaskIdentifier: "task-orders", State: state.Task.Running},
			10: {ID: 10, ApplyID: 42, TaskIdentifier: "task-users", State: state.Task.Running},
		},
		refuse:    map[int64]bool{9: true},
		refuseErr: errors.New("storage unavailable"),
	}
	svc := New(&mockStorageWithApplyStores{
		plans:   &staticPlanStore{},
		applies: applyStore,
		tasks:   taskStore,
	}, &ServerConfig{}, map[string]tern.Client{
		"east/staging": client,
	}, slog.New(slog.DiscardHandler))

	ctx := storage.WithApplyLease(t.Context(), apply.Lease())
	claimed := *apply
	var err error
	require.NotPanics(t, func() {
		_, err = svc.resumeClaimedApply(ctx, 0, &claimed, 0, "")
	})

	var drivePanic *panicsafe.Error
	require.ErrorAs(t, err, &drivePanic)
	require.True(t, applyStore.updateCalled, "the apply is failed even though a task verdict did not land")
	assert.True(t, state.IsState(applyStore.apply.State, state.Apply.Failed),
		"failed (permanent), so no claim resumes the apply through the engine again")
	assert.True(t, state.IsState(taskStore.rows[9].State, state.Task.Running),
		"the refused verdict leaves the stored row as it was, for the stranded active-task reaper")
	assert.True(t, state.IsState(taskStore.rows[10].State, state.Task.Failed),
		"a refused verdict does not stop the later tasks recording theirs")
}

// refusedVerdictLogLine is the subset of a JSON log line the refused task
// verdict test reads.
type refusedVerdictLogLine struct {
	Level               string `json:"level"`
	Msg                 string `json:"msg"`
	ApplyID             string `json:"apply_id"`
	State               string `json:"state"`
	TaskID              string `json:"task_id"`
	Table               string `json:"table"`
	StoredState         string `json:"stored_state"`
	AttemptedState      string `json:"attempted_state"`
	ApplyOperationID    *int64 `json:"apply_operation_id"`
	OperationDeployment string `json:"operation_deployment"`
}

// A drive panic is contained while storage refuses a task's failed verdict,
// and the refusal is logged by cause so an operator can triage it: a lost
// lease and a cancelled drive are warnings, a rejected value and a storage
// error are errors. Each line reports the state the rows actually hold — the
// apply's state and the task's stored state — with the refused verdict under
// its own key, and carries the operation routing attributes.
func TestFailClaimedApplyAfterDrivePanic_RefusedVerdictLogsByCause(t *testing.T) {
	cases := []struct {
		name      string
		refuseErr error
		cancel    bool
		wantLevel string
		wantMsg   string
	}{
		{"lease lost", fmt.Errorf("update task: %w", storage.ErrApplyLeaseLost), false, "WARN", "because the drive's lease was lost"},
		{"cancelled", errors.New("context canceled"), true, "WARN", "because the drive was cancelled"},
		{"value rejected", fmt.Errorf("update task: %w", storage.ErrValueRejected), false, "ERROR", "storage cannot hold a value it carries; the apply's failed verdict is attempted next"},
		{"storage error", errors.New("storage unavailable"), false, "ERROR", "storage error recording task failed verdict while containing drive panic; the apply's failed verdict is attempted next"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			logger := slog.New(slog.NewJSONHandler(&buf, nil))
			apply := &storage.Apply{
				ID:              42,
				ApplyIdentifier: "apply-42",
				Database:        "appdb",
				Environment:     "staging",
				State:           state.Apply.Running,
				LeaseOwner:      "driver-0",
				LeaseToken:      "lease-token",
			}
			applyStore := &panicContainmentApplyStore{apply: apply}
			taskStore := &snapshotTaskStore{
				rows: map[int64]storage.Task{
					9: {ID: 9, ApplyID: 42, TaskIdentifier: "task-orders", TableName: "orders", State: state.Task.WaitingForCutover},
				},
				refuse:    map[int64]bool{9: true},
				refuseErr: tc.refuseErr,
			}
			svc := New(&mockStorageWithApplyStores{
				plans:   &staticPlanStore{},
				applies: applyStore,
				tasks:   taskStore,
			}, &ServerConfig{}, map[string]tern.Client{}, logger)

			ctx := storage.WithApplyLease(t.Context(), apply.Lease())
			if tc.cancel {
				var cancel context.CancelFunc
				ctx, cancel = context.WithCancel(ctx)
				cancel()
			}
			claimed := *apply
			failed := svc.failClaimedApplyAfterDrivePanic(ctx, 0, &claimed, 0, "east", &panicsafe.Error{Value: "boom"})
			assert.True(t, failed, "the apply's failed verdict is still written after a refused task verdict")

			var refusal *refusedVerdictLogLine
			for raw := range bytes.SplitSeq(bytes.TrimSpace(buf.Bytes()), []byte("\n")) {
				var line refusedVerdictLogLine
				require.NoError(t, json.Unmarshal(raw, &line))
				if bytes.Contains([]byte(line.Msg), []byte(tc.wantMsg)) {
					refusal = &line
				}
			}
			require.NotNil(t, refusal, "no log line carried %q:\n%s", tc.wantMsg, buf.String())
			assert.Equal(t, tc.wantLevel, refusal.Level)
			assert.Equal(t, "apply-42", refusal.ApplyID)
			assert.Equal(t, state.Apply.Running, refusal.State,
				"state is the apply's, which containment has not written yet, not the refused task verdict")
			assert.Equal(t, "task-orders", refusal.TaskID)
			assert.Equal(t, "orders", refusal.Table)
			assert.Equal(t, state.Task.WaitingForCutover, refusal.StoredState,
				"stored_state is the state the task row still holds")
			assert.Equal(t, state.Task.Failed, refusal.AttemptedState)
			require.NotNil(t, refusal.ApplyOperationID, "the operation routing attributes are logged")
			assert.Equal(t, int64(0), *refusal.ApplyOperationID)
			assert.Equal(t, "east", refusal.OperationDeployment)
		})
	}
}

// A drive panic contained while holding only an operation lease fails the
// operation's tasks but leaves the parent applies row untouched: under the
// multi-operation fan-out the parent state is owned by the rollout projection,
// which settles it from the failed operation row.
func TestResumeClaimedApply_DrivePanicUnderOperationLeaseLeavesParentToProjection(t *testing.T) {
	client := &panickingResumeClient{panicValue: "corrupt operation metadata"}
	apply := &storage.Apply{
		ID:              42,
		ApplyIdentifier: "apply-42",
		Database:        "appdb",
		Deployment:      "east",
		Environment:     "staging",
		State:           state.Apply.Running,
	}
	operationID := int64(7)
	applyStore := &panicContainmentApplyStore{apply: apply}
	taskStore := &recordingTaskStore{tasks: []*storage.Task{
		{ID: 9, ApplyID: 42, ApplyOperationID: &operationID, State: state.Task.Running},
	}}
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	svc := New(&mockStorageWithApplyStores{
		plans:   &staticPlanStore{},
		applies: applyStore,
		tasks:   taskStore,
		operations: &staticOperationLookupStore{op: &storage.ApplyOperation{
			ID:         operationID,
			ApplyID:    42,
			Deployment: "east",
			State:      state.ApplyOperation.Running,
		}},
	}, &ServerConfig{}, map[string]tern.Client{
		"east/staging": client,
	}, logger)

	ctx := storage.WithOperationLease(t.Context(), storage.OperationLease{
		ApplyID:     42,
		OperationID: operationID,
		Owner:       "driver-0",
		Token:       "op-token",
	})
	var resumed bool
	var err error
	require.NotPanics(t, func() {
		resumed, err = svc.resumeClaimedApply(ctx, 0, apply, operationID, "east")
	})

	var drivePanic *panicsafe.Error
	require.ErrorAs(t, err, &drivePanic)
	assert.False(t, resumed)

	assert.False(t, applyStore.updateCalled,
		"an operation-lease-only drive must not write the parent applies row; the rollout projection owns it")
	assert.True(t, state.IsState(apply.State, state.Apply.Running))

	require.Len(t, taskStore.updated, 1, "the operation's task must be failed so the operation row can settle")
	assert.True(t, state.IsState(taskStore.updated[0].State, state.Task.Failed))
	assert.Contains(t, taskStore.updated[0].ErrorMessage, "corrupt operation metadata")
}

// unclaimableParentApplyStore backs the unclaimable-parent reconcile with a
// fixed answer from Get: a storage error, a missing row, or a parent apply.
type unclaimableParentApplyStore struct {
	storage.ApplyStore
	apply  *storage.Apply
	getErr error
}

func (s *unclaimableParentApplyStore) Get(context.Context, int64) (*storage.Apply, error) {
	if s.getErr != nil {
		return nil, s.getErr
	}
	return s.apply, nil
}

// releaseRecordingOperationStore records whether the reconcile released the
// operation lease. It embeds the interface so any other call panics, keeping
// the test honest about the code path it covers.
type releaseRecordingOperationStore struct {
	stubApplyOperationStore
	released bool
}

func (s *releaseRecordingOperationStore) ReleaseClaim(context.Context, storage.OperationLease) (bool, error) {
	s.released = true
	return true, nil
}

// When the parent apply cannot be established — the load fails or the row is
// missing — the driver must retain the operation lease it just claimed and
// fail closed: releasing on uncertainty would let a peer immediately re-claim
// into the same failure, thrashing claims, while retaining the lease bounds
// retries to the lease staleness window. Only a confirmed non-terminal parent
// releases the lease for an immediate retry.
func TestReconcileUnclaimableParent_RetainsLeaseWhenParentUnknown(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	op := &storage.ApplyOperation{
		ID:         42,
		ApplyID:    7,
		Deployment: "west",
		State:      state.ApplyOperation.Running,
	}
	opLease := storage.OperationLease{ApplyID: 7, OperationID: 42, Owner: "driver-1", Token: "token-1"}

	t.Run("parent load error", func(t *testing.T) {
		opStore := &releaseRecordingOperationStore{}
		svc := New(&recoverTestStorage{
			applies: &unclaimableParentApplyStore{getErr: errors.New("connection reset")},
			ops:     opStore,
		}, testServerConfig(), nil, logger)

		svc.reconcileUnclaimableParent(t.Context(), 1, op, opLease)

		assert.False(t, opStore.released,
			"a parent load error must retain the operation lease, not release it")
	})

	t.Run("parent missing", func(t *testing.T) {
		opStore := &releaseRecordingOperationStore{}
		svc := New(&recoverTestStorage{
			applies: &unclaimableParentApplyStore{},
			ops:     opStore,
		}, testServerConfig(), nil, logger)

		svc.reconcileUnclaimableParent(t.Context(), 1, op, opLease)

		assert.False(t, opStore.released,
			"a missing parent apply must retain the operation lease, not release it")
	})

	t.Run("non-terminal parent releases", func(t *testing.T) {
		opStore := &releaseRecordingOperationStore{}
		svc := New(&recoverTestStorage{
			applies: &unclaimableParentApplyStore{apply: &storage.Apply{
				ID:              7,
				ApplyIdentifier: "apply-unclaimable",
				Database:        "testdb",
				DatabaseType:    storage.DatabaseTypeMySQL,
				Environment:     "staging",
				State:           state.Apply.Running,
			}},
			ops: opStore,
		}, testServerConfig(), nil, logger)

		outcome := svc.reconcileUnclaimableParent(t.Context(), 1, op, opLease)

		assert.True(t, opStore.released,
			"a confirmed non-terminal parent must release the operation lease for an immediate retry")
		assert.Equal(t, claimSpent, outcome,
			"a parent held under a lease is refused until that lease ends, so the pass is spent")
	})

	t.Run("pending parent with a held row is claimed again shortly", func(t *testing.T) {
		opStore := &releaseRecordingOperationStore{}
		svc := New(&recoverTestStorage{
			applies: &unclaimableParentApplyStore{apply: &storage.Apply{
				ID:              7,
				ApplyIdentifier: "apply-row-held",
				Database:        "testdb",
				DatabaseType:    storage.DatabaseTypeMySQL,
				Environment:     "staging",
				State:           state.Apply.Pending,
			}},
			ops: opStore,
		}, testServerConfig(), nil, logger)

		outcome := svc.reconcileUnclaimableParent(t.Context(), 1, op, opLease)

		assert.True(t, opStore.released, "the operation must go back before the retry")
		assert.Equal(t, claimContended, outcome,
			"a pending parent with no lease was refused only by a held row, which frees in milliseconds")
	})

	t.Run("pending parent under a lease spends the pass", func(t *testing.T) {
		opStore := &releaseRecordingOperationStore{}
		svc := New(&recoverTestStorage{
			applies: &unclaimableParentApplyStore{apply: &storage.Apply{
				ID:              7,
				ApplyIdentifier: "apply-pending-leased",
				Database:        "testdb",
				DatabaseType:    storage.DatabaseTypeMySQL,
				Environment:     "staging",
				State:           state.Apply.Pending,
				LeaseOwner:      "peer-driver",
			}},
			ops: opStore,
		}, testServerConfig(), nil, logger)

		outcome := svc.reconcileUnclaimableParent(t.Context(), 1, op, opLease)

		assert.True(t, opStore.released)
		assert.Equal(t, claimSpent, outcome, "a parent under a lease is not retried shortly")
	})
}

// claimLadderOperationStore drives the operation-level claim ladder over a
// single operation row: the cutover probe finds nothing, and the operation
// claim leases the row while it is claimable — or fails, when a configured
// storage error or the caller's own cancelled context says so, or panics, to
// model a fault in the claim machinery itself. It counts its calls so a test
// can tell whether a tick reached the ladder at all, and records the filter
// each claim ran under.
type claimLadderOperationStore struct {
	*recoverOperationStore
	claims       int
	claimFilters []storage.OperationClaimFilter
	claimErr     error
	claimPanic   string
	// contendedClaims is how many claims in a row report that the operation
	// they would take was locked by another transaction before claims go on
	// as usual.
	contendedClaims int
	// onContendedClaim, when set, runs as a contended claim returns, with the
	// number of claims made so far, so a test can close the claim gate or
	// cancel the driver while the claim is in hand.
	onContendedClaim func(claims int)
}

func (s *claimLadderOperationStore) FindNextApplyOperationCutover(context.Context, string) (*storage.ApplyOperation, error) {
	return nil, nil
}

func (s *claimLadderOperationStore) FindNextApplyOperation(ctx context.Context, owner string, opts ...storage.OperationClaimOption) (*storage.ApplyOperation, error) {
	s.claims++
	s.claimFilters = append(s.claimFilters, storage.BuildOperationClaimFilter(opts...))
	if s.claimPanic != "" {
		panic(s.claimPanic)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if s.claimErr != nil {
		return nil, s.claimErr
	}
	if s.contendedClaims > 0 {
		s.contendedClaims--
		if s.onContendedClaim != nil {
			s.onContendedClaim(s.claims)
		}
		return nil, fmt.Errorf("apply_operation 1 of apply 1 is claimable but the claim took none: %w", storage.ErrOperationClaimContended)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.op == nil || state.IsTerminalApplyState(s.op.State) {
		return nil, nil
	}
	s.op.LeaseOwner = owner
	s.op.LeaseToken = "op-lease-token"
	op := *s.op
	return &op, nil
}

// operationClaimApplyStore serves the apply-side calls the operation-level
// claim ladder makes around an operation claim: the stop-reconciliation probe,
// the parent claim, and the post-drive reload/derivation.
type operationClaimApplyStore struct {
	storage.ApplyStore
	mu             sync.Mutex
	apply          *storage.Apply
	stopProbePanic string
	stopProbes     int
	updateCalled   bool
}

func (s *operationClaimApplyStore) FindNextApplyForStopReconciliation(context.Context, string) (*storage.Apply, error) {
	s.mu.Lock()
	s.stopProbes++
	s.mu.Unlock()
	if s.stopProbePanic != "" {
		panic(s.stopProbePanic)
	}
	return nil, nil
}

func (s *operationClaimApplyStore) FindNextApplyForOperationProjection(context.Context, string) (*storage.Apply, error) {
	return nil, nil
}

func (s *operationClaimApplyStore) ClaimApplyByID(_ context.Context, _ int64, owner string) (*storage.Apply, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.apply == nil || state.IsTerminalApplyState(s.apply.State) {
		return nil, nil
	}
	s.apply.LeaseOwner = owner
	s.apply.LeaseToken = "lease-token"
	return s.apply, nil
}

func (s *operationClaimApplyStore) Get(context.Context, int64) (*storage.Apply, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.apply == nil {
		return nil, nil
	}
	fresh := *s.apply
	return &fresh, nil
}

func (s *operationClaimApplyStore) Update(_ context.Context, apply *storage.Apply) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.updateCalled = true
	s.apply = apply
	return nil
}

func (s *operationClaimApplyStore) UpdateDerivedState(_ context.Context, _ int64, expectedState, newState, errorMessage string, _, _ *time.Time) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.apply == nil || !state.IsState(s.apply.State, expectedState) {
		return false, nil
	}
	s.apply.State = newState
	s.apply.ErrorMessage = errorMessage
	return true, nil
}

// A panic in the operation claim machinery itself (outside the engine drive)
// must not kill the driver goroutine: the tick boundary contains it and the
// driver polls again on the next tick.
func TestDriveTick_ContainsOperationClaimPanic(t *testing.T) {
	applies := &operationClaimApplyStore{}
	ops := &claimLadderOperationStore{
		recoverOperationStore: &recoverOperationStore{},
		claimPanic:            "claim scan hit a corrupt row",
	}
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	svc := New(&mockStorageWithApplyStores{applies: applies, operations: ops}, testServerConfig(), nil, logger)

	require.NotPanics(t, func() { svc.driveTick(t.Context(), 0, openClaimGate(), passPolled) })
	require.NotPanics(t, func() { svc.driveTick(t.Context(), 0, openClaimGate(), passPolled) })
	assert.Equal(t, 2, ops.claims, "the driver must keep polling after each contained panic")
}

// One driver on each pod is reserved: its operation claims skip work for an
// apply deferring its cutover, so a pod whose other drivers are all waiting on
// an operator still has a driver for everything else. Every other driver claims
// that work, and a pod with a single driver reserves nothing, so a deferred
// apply can always run somewhere.
func TestDriveTick_ReservedDriverSkipsDeferredCutoverWork(t *testing.T) {
	for _, tc := range []struct {
		name     string
		drivers  int
		driverID int
		skips    bool
	}{
		{name: "reserved driver of a pool", drivers: 4, driverID: reservedDriverID, skips: true},
		{name: "other driver of a pool", drivers: 4, driverID: reservedDriverID + 1, skips: false},
		{name: "only driver", drivers: 1, driverID: reservedDriverID, skips: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ops := &claimLadderOperationStore{recoverOperationStore: &recoverOperationStore{}}
			logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
			svc := New(&mockStorageWithApplyStores{applies: &operationClaimApplyStore{}, operations: ops}, testServerConfig(), nil, logger)
			svc.operatorDrivers.Store(int64(tc.drivers))

			svc.driveTick(t.Context(), tc.driverID, openClaimGate(), passPolled)

			require.Len(t, ops.claimFilters, 1, "the tick reaches the operation claim once")
			assert.Equal(t, tc.skips, ops.claimFilters[0].SkipDeferredCutoverWork)
		})
	}
}

// The reserved driver listens on a wake channel of its own, so a pool wake
// for an apply deferring its cutover always reaches a driver that claims it,
// never the one driver that would skip it and leave the start to the next
// poll tick. A pool that reserves nothing keeps every driver on one channel.
func TestDriverWakeChannelKeepsPoolWakesOffTheReservedDriver(t *testing.T) {
	pool := make(chan struct{}, 4)
	reserved := make(chan struct{}, 1)

	assert.Equal(t, reserved, driverWakeChannel(reservedDriverID, pool, reserved))
	assert.Equal(t, pool, driverWakeChannel(reservedDriverID+1, pool, reserved))
	assert.Equal(t, pool, driverWakeChannel(reservedDriverID, pool, nil), "a pool with no reserved driver shares one channel")
}

// A queued apply's wake and a started operation's wake both reach the pool and
// the reserved driver, so whichever kind of work is waiting starts without a
// poll tick. The reserved driver does not wake itself after its own start.
func TestWakesReachThePoolAndTheReservedDriver(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	op := &storage.ApplyOperation{ApplyID: 1, Deployment: "default"}

	newService := func() *Service {
		svc := New(&mockStorageWithApplyStores{applies: &operationClaimApplyStore{}, operations: &claimLadderOperationStore{recoverOperationStore: &recoverOperationStore{}}}, testServerConfig(), nil, logger)
		svc.stopRecovery = make(chan struct{})
		svc.operatorWake = make(chan struct{}, 4)
		svc.reservedDriverWake = make(chan struct{}, 1)
		return svc
	}

	t.Run("queued apply", func(t *testing.T) {
		svc := newService()
		svc.wakeOperator("apply-1", "payments", "staging")
		assert.Len(t, svc.operatorWake, 1)
		assert.Len(t, svc.reservedDriverWake, 1)
	})
	t.Run("started by a pool driver", func(t *testing.T) {
		svc := newService()
		svc.wakeIdleDriver(reservedDriverID+1, op)
		assert.Len(t, svc.operatorWake, 1)
		assert.Len(t, svc.reservedDriverWake, 1)
	})
	t.Run("started by the reserved driver", func(t *testing.T) {
		svc := newService()
		svc.wakeIdleDriver(reservedDriverID, op)
		assert.Len(t, svc.operatorWake, 1)
		assert.Empty(t, svc.reservedDriverWake)
	})
}

// A panic in the pre-claim stop-reconciliation probe is contained the same
// way: the driver survives and probes again on the next tick instead of
// crashing the process.
func TestDriveTick_ContainsStopReconciliationProbePanic(t *testing.T) {
	applies := &operationClaimApplyStore{stopProbePanic: "stop probe hit a corrupt row"}
	ops := &claimLadderOperationStore{recoverOperationStore: &recoverOperationStore{}}
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	svc := New(&mockStorageWithApplyStores{applies: applies, operations: ops}, testServerConfig(), nil, logger)

	require.NotPanics(t, func() { svc.driveTick(t.Context(), 0, openClaimGate(), passPolled) })
	require.NotPanics(t, func() { svc.driveTick(t.Context(), 0, openClaimGate(), passPolled) })
	assert.Equal(t, 2, applies.stopProbes, "the driver must keep probing after each contained panic")
	assert.Zero(t, ops.claims, "the panic consumed the tick before the operation claim")
}

// One poisoned apply must degrade only itself: the tick that claims its
// operation contains the drive panic, the operation row and parent apply are
// failed so neither is re-claimed, and the driver keeps claiming fresh work on
// subsequent ticks instead of crashing the process.
func TestDriveTick_ContainsDrivePanicUnderOperationClaimAndKeepsClaiming(t *testing.T) {
	client := &panickingResumeClient{panicValue: "corrupt engine metadata"}
	operationID := int64(7)
	apply := &storage.Apply{
		ID:              42,
		ApplyIdentifier: "apply-42",
		Database:        "appdb",
		Deployment:      "east",
		Environment:     "staging",
		State:           state.Apply.Running,
	}
	op := &storage.ApplyOperation{
		ID:         operationID,
		ApplyID:    42,
		Deployment: "east",
		State:      state.ApplyOperation.Running,
	}
	applies := &operationClaimApplyStore{apply: apply}
	ops := &claimLadderOperationStore{recoverOperationStore: &recoverOperationStore{op: op}}
	taskStore := &recordingTaskStore{tasks: []*storage.Task{
		{ID: 9, ApplyID: 42, ApplyOperationID: &operationID, State: state.Task.Running},
	}}
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	svc := New(&mockStorageWithApplyStores{
		plans:      &staticPlanStore{},
		applies:    applies,
		tasks:      taskStore,
		controls:   &fakeControlRequestStore{},
		operations: ops,
	}, testServerConfig(), map[string]tern.Client{
		"east/staging": client,
	}, logger)

	require.NotPanics(t, func() { svc.driveTick(t.Context(), 0, openClaimGate(), passPolled) })
	assert.Equal(t, 1, ops.claims)
	assert.True(t, state.IsState(op.State, state.ApplyOperation.Failed),
		"the poisoned operation row must be failed so it is not re-claimed")
	assert.Contains(t, op.ErrorMessage, "corrupt engine metadata")
	assert.True(t, state.IsState(applies.apply.State, state.Apply.Failed),
		"the parent apply must be failed under the dual-lease containment")

	require.NotPanics(t, func() { svc.driveTick(t.Context(), 0, openClaimGate(), passPolled) })
	assert.Equal(t, 2, ops.claims,
		"the driver must keep claiming after containing the panic, and the failed operation must not be claimable")
}

// tasklessOperationStores holds the four stores markOperationFromOwnResult
// touches for a task-less operation: its (empty) task set, the operation row as
// the drive left it, the parent apply, and the plan that decides whether an
// operation with no tasks is a legitimate VSchema-only drive.
type tasklessOperationStores struct {
	mockStorage
	tasks    storage.TaskStore
	applyOps storage.ApplyOperationStore
	applies  storage.ApplyStore
	plans    storage.PlanStore
}

func (m *tasklessOperationStores) Tasks() storage.TaskStore { return m.tasks }
func (m *tasklessOperationStores) ApplyOperations() storage.ApplyOperationStore {
	return m.applyOps
}
func (m *tasklessOperationStores) Applies() storage.ApplyStore { return m.applies }
func (m *tasklessOperationStores) Plans() storage.PlanStore    { return m.plans }

// driveWrittenApplyOperationStore returns the operation row as the drive left it
// and records any further write, so a test can assert the drive's outcome is
// read back rather than re-derived.
type driveWrittenApplyOperationStore struct {
	stubApplyOperationStore
	row     *storage.ApplyOperation
	written bool
}

func (s *driveWrittenApplyOperationStore) Get(context.Context, int64) (*storage.ApplyOperation, error) {
	return s.row, nil
}

func (s *driveWrittenApplyOperationStore) MarkFailed(context.Context, int64, string) error {
	s.written = true
	return nil
}

func (s *driveWrittenApplyOperationStore) MarkCompleted(context.Context, int64) error {
	s.written = true
	return nil
}

func (s *driveWrittenApplyOperationStore) UpdateState(context.Context, int64, string) error {
	s.written = true
	return nil
}

type stubApplyLookupStore struct {
	storage.ApplyStore
	apply *storage.Apply
}

func (s *stubApplyLookupStore) Get(context.Context, int64) (*storage.Apply, error) {
	return s.apply, nil
}

type stubPlanByIDStore struct {
	storage.PlanStore
	plan *storage.Plan
}

func (s *stubPlanByIDStore) GetByID(context.Context, int64) (*storage.Plan, error) {
	return s.plan, nil
}

// TestMarkOperationFromOwnResult_TasklessVSchemaOnlyKeepsDriveOutcome verifies
// that a task-less VSchema-only work operation is reported as already written
// whenever the drive left it terminal or paused for retry. Such an operation has no task rows to
// derive a state from, so the drive owns its outcome; an operation-lease-only
// drive also leaves the parent apply running, so re-deriving the operation from
// the parent would take the "leave claimable" branch and return updated=false —
// which stops the caller from projecting the parent and strands a failed or
// stopped rollout with its target blocked.
func TestMarkOperationFromOwnResult_TasklessVSchemaOnlyKeepsDriveOutcome(t *testing.T) {
	vschemaOnlyPlan := &storage.Plan{
		ID: 7,
		Namespaces: map[string]*storage.NamespacePlanData{
			"commerce": {Artifacts: map[string]string{storage.VSchemaArtifactName: `{"sharded":true}`}},
		},
	}

	for _, tc := range []struct {
		name       string
		driveState string
	}{
		{name: "completed", driveState: state.ApplyOperation.Completed},
		{name: "failed", driveState: state.ApplyOperation.Failed},
		{name: "stopped", driveState: state.ApplyOperation.Stopped},
		{name: "paused for retry", driveState: state.ApplyOperation.FailedRetryable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			op := &storage.ApplyOperation{
				ID:            21,
				ApplyID:       3,
				Deployment:    "region-a",
				OperationKind: storage.ApplyOperationKindWork,
			}
			opStore := &driveWrittenApplyOperationStore{
				row: &storage.ApplyOperation{ID: op.ID, ApplyID: op.ApplyID, State: tc.driveState},
			}
			logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
			svc := New(&tasklessOperationStores{
				tasks:    &stubTaskStore{},
				applyOps: opStore,
				// The parent is still running: an operation-lease-only drive never
				// writes it, and the projection this method gates has not run yet.
				applies: &stubApplyLookupStore{apply: &storage.Apply{ID: 3, PlanID: 7, State: state.Apply.Running}},
				plans:   &stubPlanByIDStore{plan: vschemaOnlyPlan},
			}, testServerConfig(), nil, logger)

			marked, err := svc.markOperationFromOwnResult(t.Context(), 1, op)
			require.NoError(t, err)
			assert.True(t, marked,
				"the drive's %s outcome must be reported as written so the caller projects the parent", tc.driveState)
			assert.False(t, opStore.written,
				"the operation row the drive already wrote must not be written again")
		})
	}
}

// TestMarkOperationFromOwnResult_TasklessVSchemaOnlyMirrorsParentWhenDriveLeftItOpen
// verifies the other half: when the drive left a task-less VSchema-only
// operation non-terminal — the retryable-failure contract, where the operator is
// meant to re-drive it — the operation mirrors the parent apply instead, and a
// still-running parent leaves the row claimable for the next poll.
func TestMarkOperationFromOwnResult_TasklessVSchemaOnlyMirrorsParentWhenDriveLeftItOpen(t *testing.T) {
	op := &storage.ApplyOperation{
		ID:            22,
		ApplyID:       4,
		Deployment:    "region-a",
		OperationKind: storage.ApplyOperationKindWork,
	}
	opStore := &driveWrittenApplyOperationStore{
		row: &storage.ApplyOperation{ID: op.ID, ApplyID: op.ApplyID, State: state.ApplyOperation.Running},
	}
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	svc := New(&tasklessOperationStores{
		tasks:    &stubTaskStore{},
		applyOps: opStore,
		applies:  &stubApplyLookupStore{apply: &storage.Apply{ID: 4, PlanID: 8, State: state.Apply.Running}},
		plans: &stubPlanByIDStore{plan: &storage.Plan{
			ID: 8,
			Namespaces: map[string]*storage.NamespacePlanData{
				"commerce": {Artifacts: map[string]string{storage.VSchemaArtifactName: `{"sharded":true}`}},
			},
		}},
	}, testServerConfig(), nil, logger)

	marked, err := svc.markOperationFromOwnResult(t.Context(), 1, op)
	require.NoError(t, err)
	assert.False(t, marked, "a still-running operation must be left claimable for a later poll")
	assert.False(t, opStore.written, "no state write should occur while the operation is still in flight")
}

// Only the projection that takes a stopped rollout back into flight reattaches
// the PR progress observer. A lost race, a rollout that was never stopped, and a
// stop settled by a cancel all leave the observer alone.
func TestRolloutLeftStop(t *testing.T) {
	for _, tc := range []struct {
		name       string
		projection applyProjectionResult
		want       bool
	}{
		{
			name:       "start resumes a stopped rollout",
			projection: applyProjectionResult{Swapped: true, PreviousState: state.Apply.Stopped, DerivedState: state.Apply.Resuming},
			want:       true,
		},
		{
			name:       "another drive won the swap",
			projection: applyProjectionResult{Swapped: false, PreviousState: state.Apply.Stopped, DerivedState: state.Apply.Resuming},
		},
		{
			name:       "rollout was already running",
			projection: applyProjectionResult{Swapped: true, PreviousState: state.Apply.Running, DerivedState: state.Apply.WaitingForCutover},
		},
		{
			name:       "cancel settles the stopped rollout",
			projection: applyProjectionResult{Swapped: true, PreviousState: state.Apply.Stopped, DerivedState: state.Apply.Cancelled},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, rolloutLeftStop(tc.projection))
		})
	}
}

// finishedClaimStateStore fails the finished-lease clear and reports the
// operation's row as the drive left it.
type finishedClaimStateStore struct {
	stubApplyOperationStore
	row     *storage.ApplyOperation
	readErr error
}

func (s *finishedClaimStateStore) ReleaseFinishedClaim(context.Context, storage.OperationLease) (bool, error) {
	return false, errors.New("connection reset")
}

func (s *finishedClaimStateStore) Get(context.Context, int64) (*storage.ApplyOperation, error) {
	return s.row, s.readErr
}

// A drive ends and its lease clear fails. The warning says what the leftover
// lease holds up, read from the row's state rather than the state the drive
// claimed it in: a failed_retryable operation's retry and its apply's expiry
// wait for the lease to go stale, while a settled operation's leftover lease
// holds up nothing.
func TestReleaseFinishedOperationClaim_WarningNamesWhatTheLeftoverLeaseHoldsUp(t *testing.T) {
	claimed := &storage.ApplyOperation{ID: 42, ApplyID: 7, Deployment: "west", State: state.ApplyOperation.FailedRetryable}
	lease := storage.OperationLease{OperationID: 42, Token: "token-1"}
	for name, tc := range map[string]struct {
		store *finishedClaimStateStore
		want  string
	}{
		"awaiting its retry": {
			store: &finishedClaimStateStore{row: &storage.ApplyOperation{ID: 42, State: state.ApplyOperation.FailedRetryable}},
			want:  "until the leftover lease goes stale, no driver claims this operation's retry and this apply's retryable expiry is deferred",
		},
		"settled": {
			store: &finishedClaimStateStore{row: &storage.ApplyOperation{ID: 42, State: state.ApplyOperation.Completed}},
			want:  "it is settled, so the leftover lease holds up nothing and goes stale on its own",
		},
		"state unreadable": {
			store: &finishedClaimStateStore{readErr: errors.New("connection reset")},
			want:  "if it ended failed_retryable, no driver claims its retry and this apply's retryable expiry is deferred until the leftover lease goes stale",
		},
	} {
		t.Run(name, func(t *testing.T) {
			var logBuf bytes.Buffer
			logger := slog.New(slog.NewJSONHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug}))
			svc := New(&mockStorageWithApplyOperations{applyOps: tc.store}, testServerConfig(), nil, logger)
			svc.releaseFinishedOperationClaim(t.Context(), 1, claimed, lease)
			assert.Contains(t, logBuf.String(), tc.want)
			assert.Contains(t, logBuf.String(), `"level":"WARN"`)
		})
	}
}
