package api

import (
	"encoding/json"
	"errors"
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
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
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
	apply := stoppedTestApply(checkpointExpiredApplyID)
	task := &storage.Task{ID: 31, TaskIdentifier: "task-checkpoint-expired", ApplyID: apply.ID, State: state.Task.Stopped}
	op := &storage.ApplyOperation{ID: 41, ApplyID: apply.ID, Deployment: DefaultDeployment, State: state.Apply.Stopped, ProgressMetadata: progressMetadata}
	controls := &memoryControlRequestStore{}
	client := &mockTernClient{cancelResp: &ternv1.CancelResponse{Accepted: true, CancelledCount: 1}}
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	svc := New(&mockStorageWithApplyStores{
		applies:    &staticApplyStore{apply: apply},
		tasks:      &capturingTaskStore{tasks: []*storage.Task{task}},
		controls:   controls,
		applyLogs:  &capturingApplyLogStore{},
		operations: &staticApplyOperationStore{operations: []*storage.ApplyOperation{op}},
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
// refused with the checkpoint_expired code, and SchemaBot records a durable
// cancel for it instead of queueing the start, so the operator can apply
// again once it reads cancelled.
func TestStartAfterCheckpointExpiredIsRefusedAndCancelled(t *testing.T) {
	f := newCheckpointExpiredFixture(t, windowMetadata(t, apitypes.ResumeWindow{State: apitypes.ResumeWindowClosed}))

	resp, err := f.start(t)
	require.Error(t, err)
	assert.Nil(t, resp)

	var expired *CheckpointExpiredError
	require.True(t, errors.As(err, &expired), "the refusal carries the expired checkpoint: %v", err)
	assert.True(t, expired.ExpiredAt.IsZero(), "a checkpoint read as expired at the stop has no deadline to name")
	assert.Equal(t, "It can no longer resume. Its checkpoint expired, so SchemaBot is cancelling it. Once it reads cancelled, apply again to begin the row copy over.", err.Error())

	var httpErr *controlOperationHTTPError
	require.True(t, errors.As(err, &httpErr))
	assert.Equal(t, http.StatusConflict, httpErr.status)
	assert.Equal(t, apitypes.ErrCodeCheckpointExpired, httpErr.code)

	cancel := f.request(t, storage.ControlOperationCancel)
	require.NotNil(t, cancel, "the refused start records a durable cancel")
	assert.Equal(t, storage.ControlRequestPending, cancel.Status)
	assert.Nil(t, f.request(t, storage.ControlOperationStart), "the refused start is not queued")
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
	assert.Contains(t, err.Error(), "Its checkpoint expired at Thu, Jan 22, 13:30 UTC, so SchemaBot is cancelling it.")
	assert.NotNil(t, f.request(t, storage.ControlOperationCancel))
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
