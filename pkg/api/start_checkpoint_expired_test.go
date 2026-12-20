package api

import (
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/clock"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/tern"
)

const checkpointExpiredApplyID = "apply-checkpoint-expired"

// checkpointExpiredNow is when the start in these tests is sent.
var checkpointExpiredNow = time.Date(2026, 1, 22, 14, 30, 0, 0, time.UTC)

// checkpointExpiredFixture is a stopped apply with one stopped operation whose
// stop stored the given progress metadata.
type checkpointExpiredFixture struct {
	svc     *Service
	apply   *storage.Apply
	control *memoryControlRequestStore
}

func newCheckpointExpiredFixture(t *testing.T, progressMetadata string) *checkpointExpiredFixture {
	t.Helper()
	return newCheckpointExpiredRolloutFixture(t, checkpointExpiredMember{state.Apply.Stopped, progressMetadata})
}

// checkpointExpiredMember is one operation of the stopped apply: its state and
// the progress metadata its last stop stored.
type checkpointExpiredMember struct {
	state            string
	progressMetadata string
}

// newCheckpointExpiredRolloutFixture is a stopped apply with one operation per
// member, as a rollout over several targets stores them.
func newCheckpointExpiredRolloutFixture(t *testing.T, members ...checkpointExpiredMember) *checkpointExpiredFixture {
	t.Helper()
	apply := stoppedTestApply(checkpointExpiredApplyID)
	task := &storage.Task{ID: 31, TaskIdentifier: "task-checkpoint-expired", ApplyID: apply.ID, State: state.Task.Stopped}
	ops := make([]*storage.ApplyOperation, 0, len(members))
	for i, member := range members {
		ops = append(ops, &storage.ApplyOperation{
			ID: int64(41 + i), ApplyID: apply.ID, Deployment: DefaultDeployment, Target: fmt.Sprintf("payments-%03d", i+1),
			State: member.state, ProgressMetadata: member.progressMetadata,
		})
	}
	controls := &memoryControlRequestStore{}
	client := &mockTernClient{}
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	svc := New(&mockStorageWithApplyStores{
		applies:    &staticApplyStore{apply: apply},
		tasks:      &capturingTaskStore{tasks: []*storage.Task{task}},
		controls:   controls,
		applyLogs:  &capturingApplyLogStore{},
		operations: &staticApplyOperationStore{operations: ops},
	}, testServerConfig(), map[string]tern.Client{"default/staging": client}, logger)
	require.NoError(t, svc.SetClock(clock.NewFake(checkpointExpiredNow)))
	return &checkpointExpiredFixture{svc: svc, apply: apply, control: controls}
}

// windowMetadata encodes window as a stop stores it on its operation.
func windowMetadata(t *testing.T, window apitypes.ResumeWindow) string {
	t.Helper()
	encoded, err := json.Marshal(window.Metadata())
	require.NoError(t, err)
	return string(encoded)
}

func (f *checkpointExpiredFixture) start(t *testing.T) (*apitypes.StartResponse, error) {
	t.Helper()
	return f.svc.ExecuteStart(t.Context(), apitypes.ControlRequest{
		ApplyID: checkpointExpiredApplyID, Environment: "staging", Caller: "github:alice@octocat/hello-world#7", SentAt: checkpointExpiredNow,
	})
}

// postStart sends the start through the HTTP route the CLI calls.
func (f *checkpointExpiredFixture) postStart(t *testing.T) *httptest.ResponseRecorder {
	t.Helper()
	mux := http.NewServeMux()
	f.svc.ConfigureRoutes(mux)
	body := `{"environment": "staging", "apply_id": "` + checkpointExpiredApplyID + `"}`
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/api/start", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	return rec
}

func (f *checkpointExpiredFixture) request(t *testing.T, operation storage.ControlOperation) *storage.ApplyControlRequest {
	t.Helper()
	req, err := f.control.GetByOperation(t.Context(), f.apply.ID, operation)
	require.NoError(t, err)
	return req
}

// A start on a stopped schema change whose checkpoint expired at its stop is
// refused with the checkpoint_expired code and records nothing, so the stopped
// apply holds no pending request against the new apply the refusal points to.
func TestStartAfterCheckpointExpiredIsRefused(t *testing.T) {
	f := newCheckpointExpiredFixture(t, windowMetadata(t, apitypes.ResumeWindow{State: apitypes.ResumeWindowClosed}))

	resp, err := f.start(t)
	require.Error(t, err)
	assert.Nil(t, resp)

	var expired *CheckpointExpiredError
	require.True(t, errors.As(err, &expired), "the refusal carries the expired checkpoint: %v", err)
	assert.True(t, expired.ExpiredAt.IsZero(), "a checkpoint read as expired at the stop has no deadline to name")
	assert.Equal(t, "It can no longer resume. Its checkpoint expired. Start a new apply.", err.Error())

	var httpErr *controlOperationHTTPError
	require.True(t, errors.As(err, &httpErr))
	assert.Equal(t, http.StatusConflict, httpErr.status)
	assert.Equal(t, apitypes.ErrCodeCheckpointExpired, httpErr.code)

	assert.Nil(t, f.request(t, storage.ControlOperationStart), "the refused start is not queued")
	assert.Nil(t, f.request(t, storage.ControlOperationCancel), "the refused start records no cancel")
}

// A window that was open at the stop but whose deadline has passed by the
// time the start arrives is refused the same way, and the refusal names when
// the checkpoint expired.
func TestStartAfterResumeDeadlinePassedIsRefused(t *testing.T) {
	resumeBy := checkpointExpiredNow.Add(-time.Hour)
	f := newCheckpointExpiredFixture(t, windowMetadata(t, apitypes.ResumeWindow{State: apitypes.ResumeWindowOpen, ResumeBy: resumeBy}))

	_, err := f.start(t)
	var expired *CheckpointExpiredError
	require.True(t, errors.As(err, &expired), "the refusal carries the expired checkpoint: %v", err)
	assert.Equal(t, resumeBy, expired.ExpiredAt)
	assert.Contains(t, err.Error(), "Its checkpoint expired at Thu, Jan 22, 13:30 UTC. Start a new apply.")
	assert.Nil(t, f.request(t, storage.ControlOperationCancel))
	assert.Nil(t, f.request(t, storage.ControlOperationStart))
}

// A start inside the window, or on an operation whose stored window SchemaBot
// cannot read, is queued as usual: the refusal only acts on a checkpoint it
// knows has expired.
func TestStartWithinResumeWindowIsQueued(t *testing.T) {
	for name, metadata := range map[string]string{
		"open window":      windowMetadata(t, apitypes.ResumeWindow{State: apitypes.ResumeWindowOpen, ResumeBy: checkpointExpiredNow.Add(time.Hour)}),
		"no window stored": "",
		"malformed window": `{"resume_window":"closing-soon"}`,
	} {
		t.Run(name, func(t *testing.T) {
			f := newCheckpointExpiredFixture(t, metadata)

			resp, err := f.start(t)
			require.NoError(t, err)
			require.NotNil(t, resp)
			assert.True(t, resp.Accepted)
			assert.NotNil(t, f.request(t, storage.ControlOperationStart), "the start is queued")
			assert.Nil(t, f.request(t, storage.ControlOperationCancel), "nothing is cancelled")
		})
	}
}

// One start resumes every member of a stopped rollout, so the start is refused
// when any stopped member's checkpoint expired, even while another member could
// still resume. A member that is not stopped resumes nothing, so a window its
// earlier stop stored does not decide the start. A window read as open at the
// latest is refused once its deadline passed, like an open one.
func TestRolloutStartAfterCheckpointExpired(t *testing.T) {
	open := windowMetadata(t, apitypes.ResumeWindow{State: apitypes.ResumeWindowOpen, ResumeBy: checkpointExpiredNow.Add(time.Hour)})
	closed := windowMetadata(t, apitypes.ResumeWindow{State: apitypes.ResumeWindowClosed})
	for name, tc := range map[string]struct {
		members []checkpointExpiredMember
		refused bool
	}{
		"one stopped member expired": {
			members: []checkpointExpiredMember{{state.Apply.Stopped, open}, {state.Apply.Stopped, closed}},
			refused: true,
		},
		"every stopped member can resume": {
			members: []checkpointExpiredMember{{state.Apply.Stopped, open}, {state.Apply.Stopped, open}},
		},
		"an expired window on a member that is not stopped": {
			members: []checkpointExpiredMember{{state.Apply.Stopped, open}, {state.Apply.Completed, closed}},
		},
		"open at the latest past its deadline": {
			members: []checkpointExpiredMember{
				{state.Apply.Stopped, open},
				{state.Apply.Stopped, windowMetadata(t, apitypes.ResumeWindow{State: apitypes.ResumeWindowOpenAtMost, ResumeBy: checkpointExpiredNow.Add(-time.Minute)})},
			},
			refused: true,
		},
	} {
		t.Run(name, func(t *testing.T) {
			f := newCheckpointExpiredRolloutFixture(t, tc.members...)

			resp, err := f.start(t)
			if tc.refused {
				var expired *CheckpointExpiredError
				require.True(t, errors.As(err, &expired), "the refusal carries the expired checkpoint: %v", err)
				assert.Nil(t, resp)
				assert.Nil(t, f.request(t, storage.ControlOperationStart), "the refused start is not queued")
				return
			}
			require.NoError(t, err)
			require.NotNil(t, resp)
			assert.True(t, resp.Accepted)
			assert.NotNil(t, f.request(t, storage.ControlOperationStart), "the start is queued")
		})
	}
}
